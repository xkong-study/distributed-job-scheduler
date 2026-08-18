package model

import (
	"time"
)

// JobStatus represents the lifecycle state of a job.
type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusScheduled JobStatus = "scheduled"
	JobStatusRunning   JobStatus = "running"
	JobStatusSuccess   JobStatus = "success"
	JobStatusFailed    JobStatus = "failed"
	JobStatusCancelled JobStatus = "cancelled"
	JobStatusRetrying  JobStatus = "retrying"
)

// ScheduleType defines how a job is triggered.
type ScheduleType string

const (
	ScheduleTypeCron     ScheduleType = "cron"
	ScheduleTypeOneShot  ScheduleType = "oneshot"
	ScheduleTypeDAG      ScheduleType = "dag"
	ScheduleTypeInterval ScheduleType = "interval"
)

// ExecuteMode defines how tasks are distributed.
type ExecuteMode string

const (
	ExecuteModeStandalone ExecuteMode = "standalone" // single worker
	ExecuteModeBroadcast  ExecuteMode = "broadcast"  // all workers
	ExecuteModeSharding   ExecuteMode = "sharding"   // split across workers
)

// Job is the top-level scheduling unit.
type Job struct {
	ID          string       `json:"id" gorm:"primaryKey;type:varchar(36)"`
	Name        string       `json:"name" gorm:"type:varchar(255);uniqueIndex"`
	Description string       `json:"description" gorm:"type:text"`
	Group       string       `json:"group" gorm:"type:varchar(128);index"`
	Status      JobStatus    `json:"status" gorm:"type:varchar(32);index"`
	Schedule    ScheduleType `json:"schedule_type" gorm:"type:varchar(32)"`

	// Cron expression or interval duration
	CronExpr     string        `json:"cron_expr,omitempty" gorm:"type:varchar(128)"`
	IntervalSecs int           `json:"interval_secs,omitempty"`
	NextFireAt   time.Time     `json:"next_fire_at" gorm:"index"`
	Timezone     string        `json:"timezone" gorm:"type:varchar(64);default:'UTC'"`

	// Execution
	ExecuteMode  ExecuteMode `json:"execute_mode" gorm:"type:varchar(32);default:'standalone'"`
	ShardCount   int         `json:"shard_count" gorm:"default:1"`
	Handler      string      `json:"handler" gorm:"type:varchar(255)"` // handler function name
	Payload      []byte      `json:"payload" gorm:"type:jsonb"`
	TimeoutSecs  int         `json:"timeout_secs" gorm:"default:300"`
	MaxRetries   int         `json:"max_retries" gorm:"default:3"`
	RetryBackoff string      `json:"retry_backoff" gorm:"type:varchar(32);default:'exponential'"` // fixed, linear, exponential

	// DAG dependencies (job IDs that must complete first)
	DependsOn []string `json:"depends_on,omitempty" gorm:"-"`
	DAGEdges  string   `json:"dag_edges,omitempty" gorm:"type:text"` // JSON encoded

	// Observability
	AlertOnFailure bool   `json:"alert_on_failure" gorm:"default:true"`
	SLAWarnMs      int    `json:"sla_warn_ms" gorm:"default:5000"`
	SLAErrorMs     int    `json:"sla_error_ms" gorm:"default:30000"`
	Tags           string `json:"tags" gorm:"type:varchar(512)"` // comma-separated

	// Audit
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	CreatedBy string    `json:"created_by" gorm:"type:varchar(128)"`
}

// TableName overrides the default table name.
func (Job) TableName() string { return "jobs" }
