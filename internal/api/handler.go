package api

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/store"
	"go.uber.org/zap"
)

// JobHandler provides REST endpoints for job CRUD and management.
type JobHandler struct {
	store  store.JobStore
	logger *zap.Logger
}

// NewJobHandler creates a JobHandler.
func NewJobHandler(s store.JobStore, logger *zap.Logger) *JobHandler {
	return &JobHandler{store: s, logger: logger.Named("api")}
}

// RegisterRoutes binds job endpoints to the router.
func (h *JobHandler) RegisterRoutes(r *gin.Engine) {
	g := r.Group("/api/v1/jobs")
	{
		g.POST("", h.Create)
		g.GET("", h.List)
		g.GET("/:id", h.Get)
		g.DELETE("/:id", h.Delete)
		g.POST("/:id/pause", h.Pause)
		g.POST("/:id/resume", h.Resume)
	}
}

// CreateJobRequest is the input for job creation.
type CreateJobRequest struct {
	Name         string            `json:"name" binding:"required"`
	Description  string            `json:"description"`
	Group        string            `json:"group"`
	ScheduleType string            `json:"schedule_type" binding:"required"` // cron, oneshot, interval, dag
	CronExpr     string            `json:"cron_expr"`
	IntervalSecs int               `json:"interval_secs"`
	ExecuteMode  string            `json:"execute_mode"` // standalone, broadcast, sharding
	ShardCount   int               `json:"shard_count"`
	Handler      string            `json:"handler" binding:"required"`
	Payload      map[string]any    `json:"payload"`
	TimeoutSecs  int               `json:"timeout_secs"`
	MaxRetries   int               `json:"max_retries"`
	Timezone     string            `json:"timezone"`
	Tags         string            `json:"tags"`
	AlertOnFailure *bool           `json:"alert_on_failure"`
	SLAWarnMs    int               `json:"sla_warn_ms"`
	SLAErrorMs   int               `json:"sla_error_ms"`
}

// Create handles POST /api/v1/jobs.
func (h *JobHandler) Create(c *gin.Context) {
	var req CreateJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Validate cron expression.
	if req.ScheduleType == "cron" {
		parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		if _, err := parser.Parse(req.CronExpr); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron expression: " + err.Error()})
			return
		}
	}

	tz := req.Timezone
	if tz == "" {
		tz = "UTC"
	}

	now := time.Now()
	var nextFire time.Time
	switch model.ScheduleType(req.ScheduleType) {
	case model.ScheduleTypeCron:
		parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		sched, _ := parser.Parse(req.CronExpr)
		nextFire = sched.Next(now)
	case model.ScheduleTypeInterval:
		nextFire = now.Add(time.Duration(req.IntervalSecs) * time.Second)
	case model.ScheduleTypeOneShot:
		nextFire = now.Add(5 * time.Second) // fire soon
	default:
		nextFire = now
	}

	timeoutSecs := req.TimeoutSecs
	if timeoutSecs == 0 {
		timeoutSecs = 300
	}
	maxRetries := req.MaxRetries
	if maxRetries == 0 {
		maxRetries = 3
	}
	executeMode := model.ExecuteModeStandalone
	if req.ExecuteMode != "" {
		executeMode = model.ExecuteMode(req.ExecuteMode)
	}
	shardCount := req.ShardCount
	if shardCount < 1 {
		shardCount = 1
	}
	alertOnFailure := true
	if req.AlertOnFailure != nil {
		alertOnFailure = *req.AlertOnFailure
	}

	job := &model.Job{
		ID:             uuid.New().String(),
		Name:           req.Name,
		Description:    req.Description,
		Group:          req.Group,
		Status:         model.JobStatusScheduled,
		Schedule:       model.ScheduleType(req.ScheduleType),
		CronExpr:       req.CronExpr,
		IntervalSecs:   req.IntervalSecs,
		NextFireAt:     nextFire,
		Timezone:       tz,
		ExecuteMode:    executeMode,
		ShardCount:     shardCount,
		Handler:        req.Handler,
		TimeoutSecs:    timeoutSecs,
		MaxRetries:     maxRetries,
		RetryBackoff:   "exponential",
		AlertOnFailure: alertOnFailure,
		SLAWarnMs:      req.SLAWarnMs,
		SLAErrorMs:     req.SLAErrorMs,
		Tags:           req.Tags,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	if err := h.store.Create(c.Request.Context(), job); err != nil {
		h.logger.Error("create job failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create job"})
		return
	}

	c.JSON(http.StatusCreated, job)
}

// List handles GET /api/v1/jobs.
func (h *JobHandler) List(c *gin.Context) {
	status := model.JobStatus(c.Query("status"))
	jobs, err := h.store.List(c.Request.Context(), status)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"jobs": jobs, "total": len(jobs)})
}

// Get handles GET /api/v1/jobs/:id.
func (h *JobHandler) Get(c *gin.Context) {
	job, err := h.store.GetByID(c.Request.Context(), c.Param("id"))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	c.JSON(http.StatusOK, job)
}

// Delete handles DELETE /api/v1/jobs/:id.
func (h *JobHandler) Delete(c *gin.Context) {
	if err := h.store.Delete(c.Request.Context(), c.Param("id")); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "job deleted"})
}

// Pause handles POST /api/v1/jobs/:id/pause.
func (h *JobHandler) Pause(c *gin.Context) {
	if err := h.store.UpdateStatus(c.Request.Context(), c.Param("id"), model.JobStatusCancelled); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "job paused"})
}

// Resume handles POST /api/v1/jobs/:id/resume.
func (h *JobHandler) Resume(c *gin.Context) {
	if err := h.store.UpdateStatus(c.Request.Context(), c.Param("id"), model.JobStatusScheduled); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "job resumed"})
}
