package spanmetrics

import (
	"context"
	"log"

	"github.com/platformbuilds/mirador-nrt-aggregator/internal/config"
	"github.com/platformbuilds/mirador-nrt-aggregator/internal/model"

	met "go.opentelemetry.io/proto/otlp/metrics/v1"
)

type processor struct{}

// New creates a new spanmetrics processor.
func New(cfg config.ProcessorCfg) *processor {
	return &processor{}
}

// Start runs the processor pipeline logic.
func (p *processor) Start(ctx context.Context, in <-chan any, out chan<- any) error {
	log.Printf("[spanmetrics] processor started")
	for {
		select {
		case <-ctx.Done():
			return nil
		case val, ok := <-in:
			if !ok {
				return nil
			}
			
			if env, ok := val.(model.Envelope); ok && env.Kind == model.KindTraces {
				rm := p.tracesToResourceMetrics(env.Bytes)
				if rm != nil {
					out <- rm
					continue
				}
			}
			
			out <- val
		}
	}
}

// tracesToResourceMetrics is a stub to allow compilation without OTLP collector protos.
func (p *processor) tracesToResourceMetrics(raw []byte) []*met.ResourceMetrics {
	_ = raw 
	return nil
}
