package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"relay/internal/jobs"
)

// SendEmail pretends to send an email. In a real implementation, this would use an email service.
type SendEmail struct{}

type emailPayload struct {
	To       string `json:"to"`
	Template string `json:"template"`
}

func (SendEmail) Execute(ctx context.Context, job *jobs.Job) error {
	var p emailPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal email payload: %w", err)
	}

	if p.To == "" {
		return errors.New("payload.to is required")
	}

	log.Printf("Sending email %q to %s", p.Template, p.To)

	// Pretend the email takes 2 seconds to send.
	// Stop early if the worker is shutting down.
	select {
	case <-time.After(2 * time.Second):
	case <-ctx.Done():
		return ctx.Err()
	}

	log.Printf("email sent to %s", p.To)
	return nil
}
