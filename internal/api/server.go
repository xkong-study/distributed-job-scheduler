package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/xiangruikong/distributed-job-scheduler/internal/election"
	"github.com/xiangruikong/distributed-job-scheduler/internal/handler"
	"github.com/xiangruikong/distributed-job-scheduler/internal/worker"
	"go.uber.org/zap"
)

// Server is the HTTP API server.
type Server struct {
	router   *gin.Engine
	logger   *zap.Logger
}

// NewServer creates and configures the HTTP server.
func NewServer(
	jobHandler *handler.JobHandler,
	le *election.LeaderElector,
	reg *worker.Registry,
	logger *zap.Logger,
) *Server {
	if logger.Core().Enabled(zap.DebugLevel) {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(requestLogger(logger))

	// Health and readiness.
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.GET("/readyz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "is_leader": le.IsLeader()})
	})

	// Leader info.
	r.GET("/api/v1/leader", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"is_leader": le.IsLeader()})
	})

	// Worker list.
	r.GET("/api/v1/workers", func(c *gin.Context) {
		alive := reg.ListAlive()
		c.JSON(http.StatusOK, gin.H{"workers": alive, "count": len(alive)})
	})

	// Register job routes.
	jobHandler.RegisterRoutes(r)

	return &Server{router: r, logger: logger}
}

// Run starts the HTTP server on the given address.
func (s *Server) Run(addr string) error {
	s.logger.Info("HTTP server starting", zap.String("addr", addr))
	return s.router.Run(addr)
}

// Router returns the underlying gin.Engine for testing.
func (s *Server) Router() *gin.Engine {
	return s.router
}

func requestLogger(logger *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()
		if len(c.Errors) > 0 {
			logger.Warn("request error",
				zap.String("method", c.Request.Method),
				zap.String("path", c.Request.URL.Path),
				zap.Int("status", c.Writer.Status()),
			)
		}
	}
}
