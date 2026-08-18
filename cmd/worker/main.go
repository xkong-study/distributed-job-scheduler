package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/worker"
	"go.uber.org/zap"
)

func main() {
	cfg := config.Load()

	logger, _ := zap.NewProduction()
	if cfg.LogLevel == "debug" {
		logger, _ = zap.NewDevelopment()
	}
	defer logger.Sync()

	logger.Info("starting worker node",
		zap.String("node_id", cfg.NodeID),
		zap.String("hostname", cfg.Hostname))

	// Register this worker.
	registry := worker.NewRegistry(logger)
	workerInfo := &model.Worker{
		ID:         cfg.NodeID,
		Addr:       cfg.Hostname + ":" + cfg.GRPCAddr(),
		Hostname:   cfg.Hostname,
		Status:     "alive",
		CPUCores:   4, // TODO: detect from runtime
		MemTotalMB: 8192,
		Labels:     "",
		LastBeatAt: time.Now(),
		JoinedAt:   time.Now(),
	}

	registry.Register(workerInfo)
	logger.Info("worker registered", zap.String("id", workerInfo.ID))

	// Heartbeat loop.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				registry.Heartbeat(cfg.NodeID)
				logger.Debug("heartbeat sent")
			}
		}
	}()

	// Worker task execution loop (stub).
	// In production, this would consume tasks from Redis and execute them.
	logger.Info("worker ready, waiting for tasks...")

	// Graceful shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("worker shutting down")
	cancel()
}
