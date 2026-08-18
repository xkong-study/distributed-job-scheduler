package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/scheduler"
	"go.uber.org/zap"
)

type mockJobStore struct {
	mock.Mock
}

func (m *mockJobStore) Create(ctx context.Context, job *model.Job) error {
	args := m.Called(ctx, job)
	return args.Error(0)
}

func (m *mockJobStore) GetByID(ctx context.Context, id string) (*model.Job, error) {
	args := m.Called(ctx, id)
	return args.Get(0).(*model.Job), args.Error(1)
}

func (m *mockJobStore) List(ctx context.Context, status model.JobStatus) ([]model.Job, error) {
	args := m.Called(ctx, status)
	return args.Get(0).([]model.Job), args.Error(1)
}

func (m *mockJobStore) FindDueJobs(ctx context.Context, now time.Time) ([]model.Job, error) {
	args := m.Called(ctx, now)
	return args.Get(0).([]model.Job), args.Error(1)
}

func (m *mockJobStore) UpdateNextFireAt(ctx context.Context, jobID string, next time.Time) error {
	args := m.Called(ctx, jobID, next)
	return args.Error(0)
}

func (m *mockJobStore) UpdateStatus(ctx context.Context, jobID string, status model.JobStatus) error {
	args := m.Called(ctx, jobID, status)
	return args.Error(0)
}

func (m *mockJobStore) Delete(ctx context.Context, jobID string) error {
	args := m.Called(ctx, jobID)
	return args.Error(0)
}

type mockTaskQueue struct {
	mock.Mock
}

func (m *mockTaskQueue) Enqueue(ctx context.Context, exec *model.Execution) error {
	args := m.Called(ctx, exec)
	return args.Error(0)
}

func TestSchedulerTickFiresDueJobs(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := &config.Config{
		TickIntervalMs: 100,
	}

	store := new(mockJobStore)
	queue := new(mockTaskQueue)

	dueJob := model.Job{
		ID:          "job-1",
		Name:        "test-job",
		Status:      model.JobStatusScheduled,
		Schedule:    model.ScheduleTypeCron,
		CronExpr:    "* * * * *",
		ExecuteMode: model.ExecuteModeStandalone,
		NextFireAt:  time.Now().Add(-1 * time.Second),
	}

	store.On("FindDueJobs", mock.Anything, mock.Anything).Return([]model.Job{dueJob}, nil)
	store.On("UpdateNextFireAt", mock.Anything, "job-1", mock.Anything).Return(nil)
	queue.On("Enqueue", mock.Anything, mock.Anything).Return(nil)

	sched := scheduler.New(cfg, store, queue, logger)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	sched.Start(ctx)
	time.Sleep(300 * time.Millisecond)
	sched.Stop()

	// Verify that FindDueJobs was called at least once.
	store.AssertCalled(t, "FindDueJobs", mock.Anything, mock.Anything)

	// Verify that Enqueue was called for the due job.
	queue.AssertCalled(t, "Enqueue", mock.Anything, mock.Anything)
}

func TestSchedulerShardingCreatesMultipleExecutions(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := &config.Config{
		TickIntervalMs: 100,
	}

	store := new(mockJobStore)
	queue := new(mockTaskQueue)

	shardedJob := model.Job{
		ID:          "job-2",
		Name:        "sharded-job",
		Status:      model.JobStatusScheduled,
		Schedule:    model.ScheduleTypeInterval,
		IntervalSecs: 60,
		ExecuteMode: model.ExecuteModeSharding,
		ShardCount:  3,
		NextFireAt:  time.Now().Add(-1 * time.Second),
	}

	store.On("FindDueJobs", mock.Anything, mock.Anything).Return([]model.Job{shardedJob}, nil)
	store.On("UpdateNextFireAt", mock.Anything, "job-2", mock.Anything).Return(nil)
	queue.On("Enqueue", mock.Anything, mock.Anything).Return(nil)

	sched := scheduler.New(cfg, store, queue, logger)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	sched.Start(ctx)
	time.Sleep(300 * time.Millisecond)
	sched.Stop()

	// Verify that Enqueue was called 3 times (once per shard).
	queue.AssertNumberOfCalls(t, "Enqueue", 3)
}

func TestSchedulerNoDueJobsDoesNotEnqueue(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := &config.Config{
		TickIntervalMs: 100,
	}

	store := new(mockJobStore)
	queue := new(mockTaskQueue)

	store.On("FindDueJobs", mock.Anything, mock.Anything).Return([]model.Job{}, nil)

	sched := scheduler.New(cfg, store, queue, logger)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	sched.Start(ctx)
	time.Sleep(200 * time.Millisecond)
	sched.Stop()

	// Verify that Enqueue was never called.
	queue.AssertNotCalled(t, "Enqueue", mock.Anything, mock.Anything)
}
