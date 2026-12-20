package config

import (
	"log"
	"os"
	"strconv"
	"time"
)

// Config holds all settings for our programs.
type Config struct {
	HTTPAddr    string
	DatabaseURL string
	RedisAddr   string

	WorkerQueue       string
	WorkerConcurrency int           // how many jobs one worker runs at the same time
	ShutdownTimeout   time.Duration // how long to wait for jobs to finish before shutting down
}

// Load reads the settings from env variables.
// If a variable is not set, a default that works with docker-compose is used.
func Load() Config {
	return Config{
		HTTPAddr:          getEnv("HTTP_ADDR", ":8090"),
		DatabaseURL:       getEnv("DATABASE_URL", "postgres://relay:relay@localhost:5433/relay?sslmode=disable"),
		RedisAddr:         getEnv("REDIS_ADDR", "localhost:6380"),
		WorkerQueue:       getEnv("WORKER_QUEUE", "default"),
		WorkerConcurrency: getEnvInt("WORKER_CONCURRENCY", 4),
		ShutdownTimeout:   getEnvDuration("SHUTDOWN_TIMEOUT", 30*time.Second),
	}
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// getEnvInt reads a whole number, like WORKER_CONCURRENCY=4. If the env variable is not set, it returns the fallback value.
func getEnvInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		log.Printf("config: %s=%q is not a number, using %d", key, value, fallback)
		return fallback
	}
	return n
}

// getEnvDuration reads a time length, like SHUTDOWN_TIMEOUT=30s.
func getEnvDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		log.Printf("config: %s=%q is not a valid duration, using %v", key, value, fallback)
		return fallback
	}
	return d
}