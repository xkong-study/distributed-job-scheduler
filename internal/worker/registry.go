package worker

import (
	"context"
	"sync"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"go.uber.org/zap"
)

// Registry tracks alive workers and provides load-balanced selection.
type Registry struct {
	mu      sync.RWMutex
	workers map[string]*model.Worker
	logger  *zap.Logger
}

// NewRegistry creates an in-memory worker registry.
func NewRegistry(logger *zap.Logger) *Registry {
	return &Registry{
		workers: make(map[string]*model.Worker),
		logger:  logger.Named("registry"),
	}
}

// Register adds or updates a worker.
func (r *Registry) Register(w *model.Worker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workers[w.ID] = w
	r.logger.Debug("worker registered", zap.String("id", w.ID), zap.String("addr", w.Addr))
}

// Heartbeat updates the last seen timestamp.
func (r *Registry) Heartbeat(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[workerID]; ok {
		w.LastBeatAt = time.Now()
		w.Status = "alive"
	}
}

// Remove marks a worker as dead.
func (r *Registry) Remove(workerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[workerID]; ok {
		w.Status = "dead"
		r.logger.Info("worker removed", zap.String("id", workerID))
	}
}

// ListAlive returns workers seen within the last 30 seconds.
func (r *Registry) ListAlive() []*model.Worker {
	r.mu.RLock()
	defer r.mu.RUnlock()

	threshold := time.Now().Add(-30 * time.Second)
	var alive []*model.Worker
	for _, w := range r.workers {
		if w.Status == "alive" && w.LastBeatAt.After(threshold) {
			alive = append(alive, w)
		}
	}
	return alive
}

// SelectWorker returns the least-loaded alive worker (round-robin stub).
func (r *Registry) SelectWorker() *model.Worker {
	alive := r.ListAlive()
	if len(alive) == 0 {
		return nil
	}
	// Simple round-robin: pick the first alive worker.
	// In production, track load and pick the least-loaded.
	return alive[0]
}

// StartReaper periodically removes stale workers.
func (r *Registry) StartReaper(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.reap()
			}
		}
	}()
}

func (r *Registry) reap() {
	r.mu.Lock()
	defer r.mu.Unlock()

	threshold := time.Now().Add(-60 * time.Second)
	for id, w := range r.workers {
		if w.LastBeatAt.Before(threshold) && w.Status == "alive" {
			w.Status = "dead"
			r.logger.Warn("worker reaped (stale heartbeat)", zap.String("id", id))
		}
	}
}
