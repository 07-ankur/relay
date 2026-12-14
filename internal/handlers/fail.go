package handlers

import (
	"context"
	"errors"

	"relay/internal/jobs"
)

// AlwaysFail always returns an error. It helps us test the failure path.
type AlwaysFail struct{}

func (AlwaysFail) Execute(ctx context.Context, job *jobs.Job) error {
	return errors.New("job failed")
}