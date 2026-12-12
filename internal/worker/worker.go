package worker

import (
	"context"
	"fmt"
	"log"
	"time"

	"relay/internal/queue"
	"relay/internal/storage"
)

// Worker takes jobs from one queue and runs them, one at a time. It is responsible for executing the job and handling any errors that may occur.
type Worker struct {
	queueName string
	queue     *queue.Queue
	store     *storage.JobStore
	handlers  map[string]Handler // job type -> handler
}

func New(queueName string, q *queue.Queue, store *storage.JobStore, handlers map[string]Handler) *Worker {
	return &Worker{
		queueName: queueName,
		queue:     q,
		store:     store,
		handlers:  handlers,
	}
}

// Run keeps taking jobs until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	log.Printf("worker: starting worker for queue %s", w.queueName)

	for {
		if ctx.Err() != nil {
			log.Printf("worker: stopping worker for queue %s", w.queueName)
			return
		}

		// Wait up to 5 seconds, then loop so we notice shutdown quickly.
		jobID, err := w.queue.Dequeue(ctx, w.queueName, 5*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			log.Printf("dequeue: %v", err)
			time.Sleep(time.Second) // don't spin if redis is down
			continue
		}
		if jobID == "" {
			continue // timeout, no job
		}

		w.process(ctx, jobID)
	}
}

// process runs a single job and saves the result.
func (w *Worker) process(ctx context.Context, jobID string) {
	started, err := w.store.MarkRunning(ctx, jobID)
	if err != nil {
		log.Printf("job %s mark running: %v", jobID, err)
		return
	}
	if !started {
		log.Printf("job %s already running or completed", jobID)
		return
	}

	job, err := w.store.Get(ctx, jobID)
	if err != nil {
		log.Printf("job %s get: %v", jobID, err)
		return
	}

	handler, found := w.handlers[job.Type]
	if !found {
		w.fail(ctx, jobID, fmt.Sprintf("no handler for job type %s", job.Type))
		return
	}

	log.Printf("job %s: running %s", jobID, job.Type)
	if err := handler.Execute(ctx, job); err != nil {
		w.fail(ctx, jobID, err.Error())
		return
	}

	if err := w.store.MarkSucceeded(ctx, jobID); err != nil {
		log.Printf("job %s mark succeeded: %v", jobID, err)
		return
	}
	log.Printf("job %s: succeeded", jobID)
}

func (w *Worker) fail(ctx context.Context, jobID, reason string) {
	log.Printf("job %s: failed: %s", jobID, reason)
	if err := w.store.MarkFailed(ctx, jobID, reason); err != nil {
		log.Printf("job %s mark failed: %v", jobID, err)
	}
}
