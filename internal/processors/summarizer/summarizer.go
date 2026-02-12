package summarizer

import (
	"context"
	"log"
	"time"
)

// Summarizer implements the pipeline.Processor interface.
type Summarizer struct {
	interval float64
}

// New creates a new Summarizer. 
// Based on your pipeline.go, this should return (*Summarizer, error) or just *Summarizer.
// I am providing the 1-value return version since your latest error suggests 
// an assignment to a single 'p' variable.
func New(interval float64) *Summarizer {
	return &Summarizer{
		interval: interval,
	}
}

// Start satisfies the Processor interface.
// It must match: Start(ctx context.Context, in <-chan any, out chan<- any) error
func (s *Summarizer) Start(ctx context.Context, in <-chan any, out chan<- any) error {
	log.Printf("[summarizer] starting with interval: %f seconds", s.interval)
	
	ticker := time.NewTicker(time.Duration(s.interval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case val, ok := <-in:
			if !ok {
				return nil
			}
			
			// --- Your Summarization Logic Here ---
			// For now, we simply pass the data through to keep the pipeline moving.
			// In a real scenario, you would aggregate 'val' and send 
			// the summary to 'out' when the ticker hits.
			
			select {
			case out <- val:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
