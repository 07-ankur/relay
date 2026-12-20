package main

import (
	"context"
	"log"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"relay/internal/api"
	"relay/internal/config"
	"relay/internal/queue"
	"relay/internal/storage"
)

func main() {
	cfg := config.Load()
	ctx := context.Background()

	// Connect to Postgres. A pool keeps several connections open and reuses them.
	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("failed to connect to database: %v", err)
	}
	defer db.Close()
	if err := db.Ping(ctx); err != nil {
		log.Fatalf("failed to ping database: %v", err)
	}

	// Connect to Redis.
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
	});
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("failed to ping Redis: %v", err)
	}

	server := api.NewServer(storage.NewJobStore(db), storage.NewWorkerStore(db), queue.New(rdb))

	log.Printf("API listening on %s", cfg.HTTPAddr)
	if err := http.ListenAndServe(cfg.HTTPAddr, server.Routes()); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}
}