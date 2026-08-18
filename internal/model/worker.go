package model

import "time"

// Worker represents a registered worker node.
type Worker struct {
	ID         string    `json:"id" gorm:"primaryKey;type:varchar(128)"`
	Addr       string    `json:"addr" gorm:"type:varchar(255)"`
	Hostname   string    `json:"hostname" gorm:"type:varchar(255)"`
	Status     string    `json:"status" gorm:"type:varchar(32)"` // alive, draining, dead
	CPUCores   int       `json:"cpu_cores"`
	MemTotalMB int       `json:"mem_total_mb"`
	Labels     string    `json:"labels" gorm:"type:varchar(512)"`
	LastBeatAt time.Time `json:"last_beat_at"`
	JoinedAt   time.Time `json:"joined_at"`
}

func (Worker) TableName() string { return "workers" }

// WorkerLoad captures current worker resource utilisation.
type WorkerLoad struct {
	WorkerID      string  `json:"worker_id"`
	RunningTasks  int     `json:"running_tasks"`
	CPUUsage      float64 `json:"cpu_usage"`
	MemUsagePct   float64 `json:"mem_usage_pct"`
	QueueDepth    int     `json:"queue_depth"`
}
