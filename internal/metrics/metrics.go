package metrics

import (
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

var (
	JobsTriggered = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "scheduler",
			Name:      "jobs_triggered_total",
			Help:      "Total number of jobs triggered by the scheduler",
		},
		[]string{"schedule_type", "execute_mode"},
	)

	ExecutionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "scheduler",
			Name:      "execution_duration_seconds",
			Help:      "Duration of task executions in seconds",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"job_name", "status"},
	)

	QueueDepth = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "scheduler",
			Name:      "queue_depth",
			Help:      "Current number of pending tasks in the queue",
		},
	)

	WorkerCount = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "scheduler",
			Name:      "alive_workers",
			Help:      "Number of alive workers",
		},
	)

	SchedulerTickErrors = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "scheduler",
			Name:      "tick_errors_total",
			Help:      "Total tick errors",
		},
	)

	DispatchLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "scheduler",
			Name:      "dispatch_latency_seconds",
			Help:      "Latency of dispatching a task to a worker",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
		},
	)
)

func init() {
	prometheus.MustRegister(
		JobsTriggered,
		ExecutionDuration,
		QueueDepth,
		WorkerCount,
		SchedulerTickErrors,
		DispatchLatency,
	)
}

// Serve starts a Prometheus metrics HTTP server on the given port.
func Serve(port int, logger *zap.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	addr := fmt.Sprintf(":%d", port)
	logger.Info("metrics server listening", zap.String("addr", addr))
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			logger.Error("metrics server failed", zap.Error(err))
		}
	}()
}
