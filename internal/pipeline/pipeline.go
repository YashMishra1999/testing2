package pipeline

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/platformbuilds/mirador-nrt-aggregator/internal/config"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/exporters/weaviate"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/model"

	// Receivers
	jl "github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/jsonlogs"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/kafka"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/otlpgrpc"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/otlphttp"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/promrw"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/receivers/pulsar"

	// Processors
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/filter"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/iforest"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/logsum"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/spanmetrics"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/summarizer"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/processors/vectorizer"
)

// Interface contracts
type Receiver interface {
	Start(ctx context.Context, out chan<- model.Envelope) error
}

type Processor interface {
	Start(ctx context.Context, in <-chan any, out chan<- any) error
}

type Exporter interface {
	Start(ctx context.Context, in <-chan model.Aggregate) error
}

func BuildAndRun(ctx context.Context, cfg *config.Config) error {
	rxFactory, err := buildReceivers(cfg)
	if err != nil {
		return err
	}
	procFactory, err := buildProcessors(cfg)
	if err != nil {
		return err
	}
	expFactory, err := buildExporters(cfg)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(cfg.Pipelines))

	for pname, p := range cfg.Pipelines {
		pname, p := pname, p
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := runSinglePipeline(ctx, pname, p, rxFactory, procFactory, expFactory); err != nil {
				select {
				case errCh <- fmt.Errorf("pipeline %q: %w", pname, err):
				default:
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-ctx.Done():
		<-done
		return nil
	case err := <-errCh:
		<-done
		return err
	}
}

func runSinglePipeline(
	ctx context.Context,
	name string,
	pl config.PipelineCfg,
	rxFactory map[string]Receiver,
	procFactory map[string]Processor,
	expFactory map[string]Exporter,
) error {
	log.Printf("[pipeline:%s] starting", name)

	rxOut := make(chan model.Envelope)
	for _, rkey := range pl.Receivers {
		r, ok := rxFactory[rkey]
		if !ok {
			return fmt.Errorf("receiver %q not found", rkey)
		}
		go func(label string, rr Receiver) {
			if err := rr.Start(ctx, rxOut); err != nil {
				log.Printf("[receiver:%s] error: %v", label, err)
			}
		}(rkey, r)
	}

	var inAny <-chan any = envelopeToAny(rxOut)
	for _, pkey := range pl.Processors {
		p, ok := procFactory[pkey]
		if !ok {
			return fmt.Errorf("processor %q not found", pkey)
		}
		outAny := make(chan any)
		go func(label string, pp Processor, in <-chan any, out chan<- any) {
			if err := pp.Start(ctx, in, out); err != nil {
				log.Printf("[processor:%s] error: %v", label, err)
			}
			close(out)
		}(pkey, p, inAny, outAny)
		inAny = outAny
	}

	finalAgg := make(chan model.Aggregate)
	go func() {
		defer close(finalAgg)
		for v := range inAny {
			if a, ok := v.(model.Aggregate); ok {
				finalAgg <- a
			}
		}
	}()

	if len(pl.Exporters) == 0 {
		log.Printf("[pipeline:%s] no exporters; aggregates will be dropped", name)
	} else {
		var expWg sync.WaitGroup
		expInputs := make([]chan model.Aggregate, 0, len(pl.Exporters))
		for _, ekey := range pl.Exporters {
			e, ok := expFactory[ekey]
			if !ok {
				return fmt.Errorf("exporter %q not found", ekey)
			}
			ch := make(chan model.Aggregate)
			expInputs = append(expInputs, ch)

			expWg.Add(1)
			go func(label string, ee Exporter, in <-chan model.Aggregate) {
				defer expWg.Done()
				if err := ee.Start(ctx, in); err != nil {
					log.Printf("[exporter:%s] error: %v", label, err)
				}
			}(ekey, e, ch)
		}

		go func() {
			defer func() {
				for _, ch := range expInputs {
					close(ch)
				}
			}()
			for a := range finalAgg {
				for _, ch := range expInputs {
					select {
					case ch <- a:
					case <-ctx.Done():
						return
					}
				}
			}
		}()

		go func() {
			<-ctx.Done()
			expWg.Wait()
			log.Printf("[pipeline:%s] exporters stopped", name)
		}()
	}

	<-ctx.Done()
	log.Printf("[pipeline:%s] stopped", name)
	return nil
}

func envelopeToAny(in <-chan model.Envelope) <-chan any {
	out := make(chan any)
	go func() {
		for v := range in {
			out <- v
		}
		close(out)
	}()
	return out
}

func buildReceivers(cfg *config.Config) (map[string]Receiver, error) {
	rx := make(map[string]Receiver, len(cfg.Receivers))
	for key, rc := range cfg.Receivers {
		var r Receiver
		switch rc.Type {
		case "otlpgrpc":
			r = otlpgrpc.New(rc)
		case "otlphttp":
			r = otlphttp.New(rc)
		case "kafka":
			kind := "metrics"
			if v, ok := rc.Extra["kind"].(string); ok && v != "" {
				kind = v
			}
			r = kafka.New(rc, kind)
		case "pulsar":
			kind := "metrics"
			if v, ok := rc.Extra["kind"].(string); ok && v != "" {
				kind = v
			}
			r = pulsar.New(rc, kind)
		case "promremotewrite", "promrw":
			r = promrw.New(rc)
		case "jsonlogs":
			switch rc.Name {
			case "http":
				r = jl.NewHTTP(rc)
			case "kafka":
				r = jl.NewKafka(rc)
			default:
				return nil, fmt.Errorf("jsonlogs receiver name %q not supported (want http|kafka)", rc.Name)
			}
		default:
			return nil, fmt.Errorf("unknown receiver type %q (key=%s)", rc.Type, key)
		}
		rx[key] = r
	}
	return rx, nil
}

func buildProcessors(cfg *config.Config) (map[string]Processor, error) {
	proc := make(map[string]Processor, len(cfg.Processors))
	for key, pc := range cfg.Processors {
		var p Processor
		switch pc.Type {
		case "spanmetrics":
			p = spanmetrics.New(pc)
		case "summarizer":
			// Fix: Match single-return New() and extract interval
			interval := 60.0
			if v, ok := pc.Extra["interval"].(float64); ok {
				interval = v
			} else if v, ok := pc.Extra["interval"].(int); ok {
				interval = float64(v)
			}
			p = summarizer.New(interval)
		case "iforest":
			p = iforest.New(pc)
		case "vectorizer":
			p = vectorizer.New(pc)
		case "logsum":
			p = logsum.New(pc)
		case "filter":
			p = filter.New(pc)
		default:
			return nil, fmt.Errorf("unknown processor type %q (key=%s)", pc.Type, key)
		}
		proc[key] = p
	}
	return proc, nil
}

func buildExporters(cfg *config.Config) (map[string]Exporter, error) {
	exp := make(map[string]Exporter, len(cfg.Exporters))
	for key, ec := range cfg.Exporters {
		var e Exporter
		switch ec.Type {
		case "weaviate":
			e = weaviate.New(ec)
		default:
			return nil, fmt.Errorf("unknown exporter type %q (key=%s)", ec.Type, key)
		}
		exp[key] = e
	}
	return exp, nil
}
