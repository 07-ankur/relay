package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"relay/internal/config"
	"relay/internal/handlers"
	"relay/internal/queue"
	"relay/internal/storage"
	"relay/internal/worker"
)

func main() {
	cfg := config.Load()

	// ctx is cancelled when you press Ctrl+C, which tells the worker to stop.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr,
	})
	defer rdb.Close()
	if err := db.Ping(ctx); err != nil {
		log.Fatalf("postgres ping: %v", err)
	}
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis: %v", err)
	}

	// Tell the worker which code runs each job type.
	jobHandlers := map[string]worker.Handler{
		"send_email":  handlers.SendEmail{},
		"always_fail": handlers.AlwaysFail{},
		"sleep":       handlers.Sleep{},
		"flaky":       handlers.Flaky{},
	}

	w := worker.New(worker.Options{
		QueueName:       cfg.WorkerQueue,
		Concurrency:     cfg.WorkerConcurrency,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Queue:           queue.New(rdb),
		Jobs:            storage.NewJobStore(db),
		Workers:         storage.NewWorkerStore(db),
		Handlers:        jobHandlers,
	})
	if err := w.Run(ctx); err != nil {
		log.Fatalf("worker: %v", err)
	}
}