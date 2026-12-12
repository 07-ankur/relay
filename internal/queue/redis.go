package queue

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// Queue is a list of job IDs stored in Redis.
type Queue struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Queue {
	return &Queue{rdb: rdb}
}

// Each queue name gets its own Redis key, like "relay:queue:default".
func key(queueName string) string {
	return "relay:queue:" + queueName
}

// Enqueue adds a job ID to the left end of the list.
func (q *Queue) Enqueue(ctx context.Context, queueName string, jobID string) error {
	return q.rdb.LPush(ctx, key(queueName), jobID).Err()
}

// Dequeue takes a job ID from the right end of the list.
func (q *Queue) Dequeue(ctx context.Context, queueName string, timeout time.Duration) (string, error) {
	result, err := q.rdb.BRPop(ctx, timeout, key(queueName)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil 
	}
	if err != nil {
		return "", err
	}
	// BRPop returns two values: the key and the value.
	return result[1], nil
}