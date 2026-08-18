package queue

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xiangruikong/distributed-job-scheduler/internal/metrics"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"go.uber.org/zap"
)

const queueKey = "scheduler:task_queue"

// RedisQueue implements scheduler.TaskQueue using Redis sorted sets.
// Score = scheduled timestamp for priority ordering.
type RedisQueue struct {
	client *redis.Client
	logger *zap.Logger
}

// NewRedisQueue creates a Redis-backed task queue.
func NewRedisQueue(client *redis.Client, logger *zap.Logger) *RedisQueue {
	return &RedisQueue{
		client: client,
		logger: logger.Named("queue"),
	}
}

// Enqueue serializes a task and pushes it to the sorted set.
func (q *RedisQueue) Enqueue(ctx context.Context, exec *model.Execution) error {
	data, err := json.Marshal(exec)
	if err != nil {
		return err
	}

	score := float64(exec.ScheduledAt.UnixMilli())
	err = q.client.ZAdd(ctx, queueKey, redis.Z{
		Score:  score,
		Member: string(data),
	}).Err()

	if err != nil {
		q.logger.Error("enqueue failed", zap.Error(err))
		return err
	}

	// Update queue depth metric.
	depth, _ := q.client.ZCard(ctx, queueKey).Result()
	metrics.QueueDepth.Set(float64(depth))

	q.logger.Debug("enqueued task",
		zap.String("exec_id", exec.ID),
		zap.String("job_id", exec.JobID))

	return nil
}

// Dequeue pops the highest-priority task (lowest score) from the queue.
func (q *RedisQueue) Dequeue(ctx context.Context, timeout time.Duration) (*model.Execution, error) {
	// Use BZPOPMIN for blocking pop with timeout.
	result, err := q.client.BZPopMin(ctx, timeout, queueKey).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil // no task available
		}
		return nil, err
	}

	var exec model.Execution
	if err := json.Unmarshal([]byte(result.Z.Member.(string)), &exec); err != nil {
		return nil, err
	}

	// Update queue depth.
	depth, _ := q.client.ZCard(ctx, queueKey).Result()
	metrics.QueueDepth.Set(float64(depth))

	return &exec, nil
}

// Size returns the current queue depth.
func (q *RedisQueue) Size(ctx context.Context) (int64, error) {
	return q.client.ZCard(ctx, queueKey).Result()
}
