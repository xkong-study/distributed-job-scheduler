package store

import (
	"context"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"gorm.io/gorm"
)

// postgresStore implements JobStore, ExecutionStore, and WorkerStore via GORM.
type postgresStore struct {
	db *gorm.DB
}

// NewPostgresStore returns a Store backed by PostgreSQL.
func NewPostgresStore(db *gorm.DB) *postgresStore {
	return &postgresStore{db: db}
}

// --- JobStore ---

func (s *postgresStore) Create(ctx context.Context, job *model.Job) error {
	return s.db.WithContext(ctx).Create(job).Error
}

func (s *postgresStore) GetByID(ctx context.Context, id string) (*model.Job, error) {
	var job model.Job
	err := s.db.WithContext(ctx).Where("id = ?", id).First(&job).Error
	return &job, err
}

func (s *postgresStore) List(ctx context.Context, status model.JobStatus) ([]model.Job, error) {
	var jobs []model.Job
	q := s.db.WithContext(ctx)
	if status != "" {
		q = q.Where("status = ?", status)
	}
	err := q.Order("created_at DESC").Find(&jobs).Error
	return jobs, err
}

func (s *postgresStore) FindDueJobs(ctx context.Context, now time.Time) ([]model.Job, error) {
	var jobs []model.Job
	err := s.db.WithContext(ctx).
		Where("next_fire_at <= ? AND status = ?", now, model.JobStatusScheduled).
		Limit(500).
		Find(&jobs).Error
	return jobs, err
}

func (s *postgresStore) UpdateNextFireAt(ctx context.Context, jobID string, next time.Time) error {
	return s.db.WithContext(ctx).
		Model(&model.Job{}).
		Where("id = ?", jobID).
		Update("next_fire_at", next).Error
}

func (s *postgresStore) UpdateStatus(ctx context.Context, jobID string, status model.JobStatus) error {
	return s.db.WithContext(ctx).
		Model(&model.Job{}).
		Where("id = ?", jobID).
		Update("status", status).Error
}

func (s *postgresStore) Delete(ctx context.Context, jobID string) error {
	return s.db.WithContext(ctx).Delete(&model.Job{}, "id = ?", jobID).Error
}

// --- ExecutionStore ---

func (s *postgresStore) CreateExecution(ctx context.Context, exec *model.Execution) error {
	return s.db.WithContext(ctx).Create(exec).Error
}

func (s *postgresStore) GetExecutionByID(ctx context.Context, id string) (*model.Execution, error) {
	var exec model.Execution
	err := s.db.WithContext(ctx).Where("id = ?", id).First(&exec).Error
	return &exec, err
}

func (s *postgresStore) ListByJob(ctx context.Context, jobID string, limit int) ([]model.Execution, error) {
	var execs []model.Execution
	q := s.db.WithContext(ctx).Where("job_id = ?", jobID).Order("created_at DESC")
	if limit > 0 {
		q = q.Limit(limit)
	}
	err := q.Find(&execs).Error
	return execs, err
}

func (s *postgresStore) UpdateExecutionStatus(ctx context.Context, execID string, status model.TaskStatus, output, errMsg string) error {
	updates := map[string]any{
		"status":    status,
		"output":    output,
		"error_msg": errMsg,
	}
	if status == model.TaskStatusSuccess {
		updates["finished_at"] = time.Now()
	}
	return s.db.WithContext(ctx).Model(&model.Execution{}).Where("id = ?", execID).Updates(updates).Error
}

// --- WorkerStore ---

func (s *postgresStore) Upsert(ctx context.Context, w *model.Worker) error {
	return s.db.WithContext(ctx).
		Where("id = ?", w.ID).
		Assign(*w).
		FirstOrCreate(w).Error
}

func (s *postgresStore) ListAlive(ctx context.Context) ([]model.Worker, error) {
	threshold := time.Now().Add(-30 * time.Second)
	var workers []model.Worker
	err := s.db.WithContext(ctx).
		Where("status = ? AND last_beat_at > ?", "alive", threshold).
		Find(&workers).Error
	return workers, err
}

func (s *postgresStore) MarkDead(ctx context.Context, workerID string) error {
	return s.db.WithContext(ctx).
		Model(&model.Worker{}).
		Where("id = ?", workerID).
		Update("status", "dead").Error
}
