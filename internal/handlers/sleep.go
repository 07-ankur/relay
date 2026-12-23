package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"relay/internal/jobs"
)

// Sleep waits for a number of seconds. It stands in for any slow job,
// and helps us test concurrency and shutdown.
type Sleep struct{}

type sleepPayload struct {
	Seconds int `json:"seconds"`
}

func (Sleep) Execute(ctx context.Context, job *jobs.Job) error {
	var p sleepPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return jobs.Permanent(fmt.Errorf("bad payload: %w", err))
	}
	if p.Seconds <= 0 {
		p.Seconds = 5
	}

	log.Printf("job %s: sleeping %ds", job.ID, p.Seconds)
	select {
	case <-time.After(time.Duration(p.Seconds) * time.Second):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}