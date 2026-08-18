package store

import (
	"context"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
)

// JobStore defines persistence operations for jobs.
type JobStore interface {
	// Create persists a new job.
	Create(ctx context.Context, job *model.Job) error
	// GetByID retrieves a job by its ID.
	GetByID(ctx context.Context, id string) (*model.Job, error)
	// List returns all jobs, optionally filtered by status.
	List(ctx context.Context, status model.JobStatus) ([]model.Job, error)
	// FindDueJobs returns jobs whose NextFireAt <= now.
	FindDueJobs(ctx context.Context, now time.Time) ([]model.Job, error)
	// UpdateNextFireAt persists the next fire time.
	UpdateNextFireAt(ctx context.Context, jobID string, next time.Time) error
	// UpdateStatus transitions a job to a new status.
	UpdateStatus(ctx context.Context, jobID string, status model.JobStatus) error
	// Delete removes a job.
	Delete(ctx context.Context, jobID string) error
}

// ExecutionStore defines persistence operations for executions.
type ExecutionStore interface {
	Create(ctx context.Context, exec *model.Execution) error
	GetByID(ctx context.Context, id string) (*model.Execution, error)
	ListByJob(ctx context.Context, jobID string, limit int) ([]model.Execution, error)
	UpdateStatus(ctx context.Context, execID string, status model.TaskStatus, output, errMsg string) error
}

// WorkerStore defines persistence operations for workers.
type WorkerStore interface {
	Upsert(ctx context.Context, w *model.Worker) error
	ListAlive(ctx context.Context) ([]model.Worker, error)
	MarkDead(ctx context.Context, workerID string) error
}
