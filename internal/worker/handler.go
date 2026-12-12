package worker

import (
	"context"

	"relay/internal/jobs"
)

// Handler runs one type of job, such as "send_email" or "generate_report". It is responsible for executing the job and handling any errors that may occur.
type Handler interface {
	Execute(ctx context.Context, job *jobs.Job) error
}