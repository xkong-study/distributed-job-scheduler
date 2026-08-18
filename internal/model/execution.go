package model

import (
	"time"
)

// TaskStatus represents the state of an individual task execution.
type TaskStatus string

const (
	TaskStatusPending  TaskStatus = "pending"
	TaskStatusRunning  TaskStatus = "running"
	TaskStatusSuccess  TaskStatus = "success"
	TaskStatusFailed   TaskStatus = "failed"
	TaskStatusTimeout  TaskStatus = "timeout"
	TaskStatusCancelled TaskStatus = "cancelled"
)

// Execution represents one triggered run of a Job.
type Execution struct {
	ID          string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	JobID       string    `json:"job_id" gorm:"type:varchar(36);index"`
	JobName     string    `json:"job_name" gorm:"type:varchar(255)"`
	Status      TaskStatus `json:"status" gorm:"type:varchar(32);index"`
	ShardIndex  int       `json:"shard_index"`
	TotalShards int       `json:"total_shards"`

	// Routing
	WorkerID   string `json:"worker_id" gorm:"type:varchar(128);index"`
	WorkerAddr string `json:"worker_addr" gorm:"type:varchar(255)"`

	// Timing
	ScheduledAt time.Time  `json:"scheduled_at"`
	StartedAt   *time.Time `json:"started_at"`
	FinishedAt  *time.Time `json:"finished_at"`
	DurationMs  int64      `json:"duration_ms"`

	// Result
	Output    string `json:"output" gorm:"type:text"`
	ErrorMsg  string `json:"error_msg" gorm:"type:text"`
	RetryCount int   `json:"retry_count" gorm:"default:0"`

	CreatedAt time.Time `json:"created_at"`
}

func (Execution) TableName() string { return "executions" }

// DAGNode represents a node in a DAG pipeline.
type DAGNode struct {
	ID        string   `json:"id"`
	JobID     string   `json:"job_id"`
	DependsOn []string `json:"depends_on"`
	Status    TaskStatus `json:"status"`
}

// DAGPipeline represents a full DAG execution graph.
type DAGPipeline struct {
	ID        string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	Name      string    `json:"name" gorm:"type:varchar(255)"`
	Nodes     string    `json:"nodes" gorm:"type:text"` // JSON []DAGNode
	Status    JobStatus `json:"status" gorm:"type:varchar(32)"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (DAGPipeline) TableName() string { return "dag_pipelines" }
