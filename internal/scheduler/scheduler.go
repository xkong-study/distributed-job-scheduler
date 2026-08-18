package scheduler

import (
	"context"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"github.com/xiangruikong/distributed-job-scheduler/internal/metrics"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/store"
	"go.uber.org/zap"
)

// Scheduler is the core tick loop that fires due jobs.
// Only the leader node runs this; followers stay idle.
type Scheduler struct {
	cfg     *config.Config
	store   store.JobStore
	queue   TaskQueue
	logger  *zap.Logger
	parser  cron.Parser

	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// TaskQueue is the interface the scheduler uses to enqueue work.
type TaskQueue interface {
	Enqueue(ctx context.Context, exec *model.Execution) error
}

// New creates a Scheduler.
func New(cfg *config.Config, s store.JobStore, q TaskQueue, logger *zap.Logger) *Scheduler {
	return &Scheduler{
		cfg:    cfg,
		store:  s,
		queue:  q,
		logger: logger.Named("scheduler"),
		parser: cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow),
		stopCh: make(chan struct{}),
	}
}

// Start begins the tick loop.
func (s *Scheduler) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(time.Duration(s.cfg.TickIntervalMs) * time.Millisecond)
		defer ticker.Stop()

		s.logger.Info("scheduler started", zap.Int("tick_ms", s.cfg.TickIntervalMs))

		for {
			select {
			case <-ctx.Done():
				s.logger.Info("scheduler stopped (context)")
				return
			case <-s.stopCh:
				s.logger.Info("scheduler stopped (signal)")
				return
			case now := <-ticker.C:
				s.tick(ctx, now)
			}
		}
	}()
}

// Stop halts the scheduler and waits for the tick loop to finish.
func (s *Scheduler) Stop() {
	close(s.stopCh)
	s.wg.Wait()
}

// tick scans for due jobs and enqueues executions.
func (s *Scheduler) tick(ctx context.Context, now time.Time) {
	jobs, err := s.store.FindDueJobs(ctx, now)
	if err != nil {
		s.logger.Error("failed to find due jobs", zap.Error(err))
		metrics.SchedulerTickErrors.Inc()
		return
	}

	if len(jobs) > 0 {
		s.logger.Debug("tick found due jobs", zap.Int("count", len(jobs)))
	}

	for _, job := range jobs {
		s.fireJob(ctx, &job, now)
	}
}

// fireJob creates an Execution record and enqueues it for dispatch.
func (s *Scheduler) fireJob(ctx context.Context, job *model.Job, now time.Time) {
	switch job.ExecuteMode {
	case model.ExecuteModeSharding:
		s.fireSharded(ctx, job, now)
	case model.ExecuteModeBroadcast:
		s.fireBroadcast(ctx, job, now)
	default:
		s.fireStandalone(ctx, job, now)
	}

	// Advance next fire time for recurring jobs.
	s.advanceNextFire(ctx, job, now)

	metrics.JobsTriggered.WithLabelValues(string(job.Schedule), string(job.ExecuteMode)).Inc()
}

func (s *Scheduler) fireStandalone(ctx context.Context, job *model.Job, now time.Time) {
	exec := &model.Execution{
		ID:          newID(),
		JobID:       job.ID,
		JobName:     job.Name,
		Status:      model.TaskStatusPending,
		ShardIndex:  0,
		TotalShards: 1,
		ScheduledAt: now,
	}
	if err := s.queue.Enqueue(ctx, exec); err != nil {
		s.logger.Error("enqueue failed", zap.String("job", job.ID), zap.Error(err))
	}
}

func (s *Scheduler) fireSharded(ctx context.Context, job *model.Job, now time.Time) {
	shards := job.ShardCount
	if shards < 1 {
		shards = 1
	}
	for i := 0; i < shards; i++ {
		exec := &model.Execution{
			ID:          newID(),
			JobID:       job.ID,
			JobName:     job.Name,
			Status:      model.TaskStatusPending,
			ShardIndex:  i,
			TotalShards: shards,
			ScheduledAt: now,
		}
		if err := s.queue.Enqueue(ctx, exec); err != nil {
			s.logger.Error("enqueue shard failed",
				zap.String("job", job.ID), zap.Int("shard", i), zap.Error(err))
		}
	}
}

func (s *Scheduler) fireBroadcast(ctx context.Context, job *model.Job, now time.Time) {
	// Broadcast mode enqueues a single task; the dispatcher fans it out.
	exec := &model.Execution{
		ID:          newID(),
		JobID:       job.ID,
		JobName:     job.Name,
		Status:      model.TaskStatusPending,
		ShardIndex:  -1, // sentinel: dispatcher fans out to all alive workers
		TotalShards: 0,
		ScheduledAt: now,
	}
	if err := s.queue.Enqueue(ctx, exec); err != nil {
		s.logger.Error("enqueue broadcast failed", zap.String("job", job.ID), zap.Error(err))
	}
}

// advanceNextFire computes and persists the next fire time.
func (s *Scheduler) advanceNextFire(ctx context.Context, job *model.Job, now time.Time) {
	switch job.Schedule {
	case model.ScheduleTypeCron:
		sched, err := s.parser.Parse(job.CronExpr)
		if err != nil {
			s.logger.Error("invalid cron expr", zap.String("job", job.ID), zap.Error(err))
			return
		}
		next := sched.Next(now)
		_ = s.store.UpdateNextFireAt(ctx, job.ID, next)

	case model.ScheduleTypeInterval:
		next := now.Add(time.Duration(job.IntervalSecs) * time.Second)
		_ = s.store.UpdateNextFireAt(ctx, job.ID, next)

	case model.ScheduleTypeOneShot:
		// One-shot jobs are marked inactive after firing.
		_ = s.store.UpdateStatus(ctx, job.ID, model.JobStatusSuccess)
	}
}

func newID() string {
	return time.Now().Format("20060102150405") + "-" + randHex(8)
}
