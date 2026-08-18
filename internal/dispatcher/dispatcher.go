package dispatcher

import (
	"context"
	"sync"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/metrics"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/queue"
	"github.com/xiangruikong/distributed-job-scheduler/internal/store"
	"github.com/xiangruikong/distributed-job-scheduler/internal/worker"
	"go.uber.org/zap"
)

// Dispatcher consumes tasks from the queue and routes them to workers.
type Dispatcher struct {
	queue    *queue.RedisQueue
	store    store.WorkerStore
	registry *worker.Registry
	logger   *zap.Logger

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a Dispatcher.
func New(q *queue.RedisQueue, s store.WorkerStore, reg *worker.Registry, logger *zap.Logger) *Dispatcher {
	return &Dispatcher{
		queue:    q,
		store:    s,
		registry: reg,
		logger:   logger.Named("dispatcher"),
		stopCh:   make(chan struct{}),
	}
}

// Start begins the dispatch loop.
func (d *Dispatcher) Start(ctx context.Context, concurrency int) {
	for i := 0; i < concurrency; i++ {
		d.wg.Add(1)
		go d.loop(ctx, i)
	}
	d.logger.Info("dispatcher started", zap.Int("workers", concurrency))
}

// Stop halts the dispatcher.
func (d *Dispatcher) Stop() {
	close(d.stopCh)
	d.wg.Wait()
}

func (d *Dispatcher) loop(ctx context.Context, id int) {
	defer d.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stopCh:
			return
		default:
		}

		exec, err := d.queue.Dequeue(ctx, 2*time.Second)
		if err != nil {
			d.logger.Error("dequeue error", zap.Int("worker_id", id), zap.Error(err))
			continue
		}
		if exec == nil {
			continue // timeout, retry
		}

		start := time.Now()
		d.dispatch(ctx, exec)
		metrics.DispatchLatency.Observe(time.Since(start).Seconds())
	}
}

// dispatch routes a single execution to an appropriate worker.
func (d *Dispatcher) dispatch(ctx context.Context, exec *model.Execution) {
	// Broadcast mode: fan out to all alive workers.
	if exec.ShardIndex == -1 {
		d.dispatchBroadcast(ctx, exec)
		return
	}

	// Select a worker based on load balancing.
	w := d.registry.SelectWorker()
	if w == nil {
		d.logger.Warn("no alive workers available", zap.String("exec", exec.ID))
		// Re-enqueue with a delay.
		time.AfterFunc(5*time.Second, func() {
			_ = d.queue.Enqueue(ctx, exec)
		})
		return
	}

	exec.WorkerID = w.ID
	exec.WorkerAddr = w.Addr
	exec.Status = model.TaskStatusRunning
	now := time.Now()
	exec.StartedAt = &now

	d.logger.Info("dispatching task",
		zap.String("exec", exec.ID),
		zap.String("job", exec.JobID),
		zap.String("worker", w.ID))

	// In a real system, this would be a gRPC call to the worker.
	// For now, we log the dispatch.
	d.logger.Debug("task dispatched (stub)",
		zap.String("exec", exec.ID),
		zap.String("worker_addr", w.Addr))
}

func (d *Dispatcher) dispatchBroadcast(ctx context.Context, exec *model.Execution) {
	workers := d.registry.ListAlive()
	d.logger.Info("broadcast dispatch",
		zap.String("exec", exec.ID),
		zap.Int("workers", len(workers)))

	for i, w := range workers {
		// Clone execution for each worker.
		clone := *exec
		clone.ID = exec.ID + "-" + string(rune('A'+i))
		clone.WorkerID = w.ID
		clone.WorkerAddr = w.Addr
		clone.ShardIndex = i
		clone.TotalShards = len(workers)
		clone.Status = model.TaskStatusRunning
		now := time.Now()
		clone.StartedAt = &now

		d.logger.Debug("broadcast to worker",
			zap.String("exec", clone.ID),
			zap.String("worker", w.ID))
	}
}
