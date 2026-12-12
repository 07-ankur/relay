package config

import "os"

// Config holds all settings for our programs.
type Config struct {
	HTTPAddr    string
	DatabaseURL string
	RedisAddr   string
	WorkerQueue string
}

// Load reads the settings from env variables.
// If a variable is not set, a default that works with docker-compose is used.
func Load() Config{
	return Config{
		HTTPAddr:    getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL: getEnv("DATABASE_URL", "postgres://relay:relay@localhost:5433/relay?sslmode=disable"),
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6380"),
		WorkerQueue: getEnv("WORKER_QUEUE", "default"),
	}
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
