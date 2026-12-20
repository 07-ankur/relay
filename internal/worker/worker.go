package worker

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"relay/internal/jobs"
	"relay/internal/queue"
	"relay/internal/storage"
)

// How often the worker tells the database it is alive.
const heartbeatInterval = 5 * time.Second

// Options is everything needed to build a Worker.
type Options struct {
	QueueName       string
	Concurrency     int           // how many jobs run at the same time
	ShutdownTimeout time.Duration // how long to wait for running jobs on shutdown
	Queue           *queue.Queue
	Jobs            *storage.JobStore
	Workers         *storage.WorkerStore
	Handlers        map[string]Handler // job type -> handler
}

// Worker takes jobs from one queue and runs several of them at the same time.
type Worker struct {
	id         string
	hostname   string
	opts       Options
	activeJobs atomic.Int64 // jobs running right now; safe to change from many goroutines
}

func New(opts Options) *Worker {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}
	if opts.Concurrency < 1 {
		opts.Concurrency = 1
	}
	return &Worker{
		// Example ID: "my-laptop-3f2a9c1b". The random part keeps IDs unique
		// when several workers run on the same machine.
		id:       fmt.Sprintf("%s-%s", hostname, uuid.NewString()[:8]),
		hostname: hostname,
		opts:     opts,
	}
}

// Run registers the worker, starts the pool and the heartbeat,
// and blocks until ctx is cancelled and shutdown is finished.
func (w *Worker) Run(ctx context.Context) error {
	err := w.opts.Workers.Register(ctx, storage.WorkerInfo{
		ID:          w.id,
		Hostname:    w.hostname,
		Queue:       w.opts.QueueName,
		Concurrency: w.opts.Concurrency,
	})
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	log.Printf("worker %s: started on queue %q with %d slots", w.id, w.opts.QueueName, w.opts.Concurrency)

	// jobCtx is given to running jobs. Ctrl+C does NOT cancel it, so jobs
	// get a chance to finish. We only cancel it if shutdown takes too long.
	jobCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	// The heartbeat has its own context too. It must keep running while
	// the last jobs finish, so the worker does not look dead during shutdown.
	heartbeatCtx, stopHeartbeat := context.WithCancel(context.Background())
	heartbeatDone := make(chan struct{})
	go func() {
		w.heartbeatLoop(heartbeatCtx)
		close(heartbeatDone)
	}()

	// Start the pool: a fixed number of goroutines, each taking one job at a time.
	var wg sync.WaitGroup
	for slot := 1; slot <= w.opts.Concurrency; slot++ {
		wg.Go(func() {
			w.fetchLoop(ctx, jobCtx, slot)
		})
	}

	// Wait here until someone presses Ctrl+C.
	<-ctx.Done()
	log.Printf("worker %s: shutting down, waiting up to %s for %d running job(s)",
		w.id, w.opts.ShutdownTimeout, w.activeJobs.Load())

	// wg.Wait() blocks, so run it in a goroutine and get told when it is done.
	allDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(allDone)
	}()

	select {
	case <-allDone:
		log.Printf("worker %s: all running jobs finished", w.id)
	case <-time.After(w.opts.ShutdownTimeout):
		log.Printf("worker %s: shutdown timeout reached, stopping running jobs", w.id)
		cancelJobs()
		<-allDone
	}

	stopHeartbeat()
	<-heartbeatDone

	// ctx is already cancelled, so the last database write needs a fresh one.
	saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.opts.Workers.MarkStopped(saveCtx, w.id); err != nil {
		log.Printf("worker %s: mark stopped: %v", w.id, err)
	}
	log.Printf("worker %s: stopped", w.id)
	return nil
}

// How long one Redis wait lasts. go-redis does not stop a waiting BRPOP
// when ctx is cancelled, so this is also the longest an idle worker
// takes to notice Ctrl+C.
const dequeueWait = 2 * time.Second

// fetchLoop is what each goroutine in the pool runs.
// ctx stops it taking new jobs. jobCtx is passed on to the job itself.
func (w *Worker) fetchLoop(ctx, jobCtx context.Context, slot int) {
	for {
		if ctx.Err() != nil {
			return
		}

		jobID, err := w.opts.Queue.Dequeue(ctx, w.opts.QueueName, dequeueWait)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("slot %d: dequeue: %v", slot, err)
			time.Sleep(time.Second) // don't spin if Redis is down
			continue
		}
		if jobID == "" {
			continue // timeout, no job
		}

		// Shutdown started while we were waiting, but Redis still gave us
		// a job. Put it back so it isn't lost, and stop.
		if ctx.Err() != nil {
			w.putBack(slot, jobID)
			return
		}

		w.process(jobCtx, slot, jobID)
	}
}

// putBack returns a job ID we took from Redis but won't run.
func (w *Worker) putBack(slot int, jobID string) {
	saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.opts.Queue.Enqueue(saveCtx, w.opts.QueueName, jobID); err != nil {
		log.Printf("slot %d: job %s: put back: %v", slot, jobID, err)
		return
	}
	log.Printf("slot %d: job %s: shutting down, put back in queue", slot, jobID)
}

// process runs a single job and saves the result.
func (w *Worker) process(ctx context.Context, slot int, jobID string) {
	w.activeJobs.Add(1)
	defer w.activeJobs.Add(-1)

	started, err := w.opts.Jobs.MarkRunning(ctx, jobID, w.id)
	if err != nil {
		log.Printf("slot %d: job %s: mark running: %v", slot, jobID, err)
		return
	}
	if !started {
		log.Printf("slot %d: job %s: already running or completed", slot, jobID)
		return
	}

	job, err := w.opts.Jobs.Get(ctx, jobID)
	if err != nil {
		log.Printf("slot %d: job %s: get: %v", slot, jobID, err)
		return
	}

	handler, found := w.opts.Handlers[job.Type]
	if !found {
		w.fail(ctx, slot, jobID, fmt.Sprintf("no handler for job type %q", job.Type))
		return
	}

	log.Printf("slot %d: job %s: running %s", slot, jobID, job.Type)
	err = handler.Execute(ctx, job)

	// Save the result with a fresh, short timeout. We can't use ctx here,
	// because it may have just been cancelled by shutdown. Create it only
	// now, after the job, so the job's own run time doesn't use it up.
	saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	switch {
	case err == nil:
		if err := w.opts.Jobs.MarkSucceeded(saveCtx, jobID); err != nil {
			log.Printf("slot %d: job %s: mark succeeded: %v", slot, jobID, err)
			return
		}
		log.Printf("slot %d: job %s: succeeded", slot, jobID)
	case ctx.Err() != nil:
		// We stopped this job ourselves during shutdown. It did not really
		// fail, so put it back in the queue for another worker.
		w.requeue(saveCtx, slot, job)
	default:
		w.fail(saveCtx, slot, jobID, err.Error())
	}
}

func (w *Worker) fail(ctx context.Context, slot int, jobID, reason string) {
	log.Printf("slot %d: job %s: failed: %s", slot, jobID, reason)
	if err := w.opts.Jobs.MarkFailed(ctx, jobID, reason); err != nil {
		log.Printf("slot %d: job %s: mark failed: %v", slot, jobID, err)
	}
}

func (w *Worker) requeue(ctx context.Context, slot int, job *jobs.Job) {
	if err := w.opts.Jobs.Requeue(ctx, job.ID); err != nil {
		log.Printf("slot %d: job %s: requeue: %v", slot, job.ID, err)
		return
	}
	if err := w.opts.Queue.Enqueue(ctx, job.Queue, job.ID); err != nil {
		log.Printf("slot %d: job %s: enqueue: %v", slot, job.ID, err)
		return
	}
	log.Printf("slot %d: job %s: interrupted by shutdown, put back in queue", slot, job.ID)
}

// heartbeatLoop updates last_heartbeat every few seconds until ctx is cancelled.
func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := w.opts.Workers.Heartbeat(ctx, w.id, int(w.activeJobs.Load()))
			if err != nil && ctx.Err() == nil {
				log.Printf("worker %s: heartbeat: %v", w.id, err)
			}
		}
	}
}