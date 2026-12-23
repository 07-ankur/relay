package handlers

import (
	"context"
	"encoding/json"
	"fmt"

	"relay/internal/jobs"
)

// Flaky fails the first few times it runs, then works. It acts like a
// service that is down for a moment, and lets us watch retries work.
type Flaky struct{}

type flakyPayload struct {
	FailTimes int `json:"fail_times"` // how many attempts fail before one works
}

func (Flaky) Execute(ctx context.Context, job *jobs.Job) error {
	var p flakyPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		// A broken payload stays broken, so retrying would be pointless.
		return jobs.Permanent(fmt.Errorf("bad payload: %w", err))
	}
	if job.Attempts <= p.FailTimes {
		return fmt.Errorf("service unavailable (attempt %d)", job.Attempts)
	}
	return nil
}