package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xiangruikong/distributed-job-scheduler/internal/api"
	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"github.com/xiangruikong/distributed-job-scheduler/internal/dag"
	"github.com/xiangruikong/distributed-job-scheduler/internal/dispatcher"
	"github.com/xiangruikong/distributed-job-scheduler/internal/election"
	"github.com/xiangruikong/distributed-job-scheduler/internal/handler"
	"github.com/xiangruikong/distributed-job-scheduler/internal/metrics"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"github.com/xiangruikong/distributed-job-scheduler/internal/queue"
	"github.com/xiangruikong/distributed-job-scheduler/internal/scheduler"
	"github.com/xiangruikong/distributed-job-scheduler/internal/store"
	"github.com/xiangruikong/distributed-job-scheduler/internal/worker"
	"go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func main() {
	cfg := config.Load()

	// Initialize logger.
	logger, _ := zap.NewProduction()
	if cfg.LogLevel == "debug" {
		logger, _ = zap.NewDevelopment()
	}
	defer logger.Sync()

	logger.Info("starting scheduler node",
		zap.String("node_id", cfg.NodeID),
		zap.String("hostname", cfg.Hostname))

	// Connect to etcd.
	etcdClient, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		logger.Fatal("failed to connect to etcd", zap.Error(err))
	}
	defer etcdClient.Close()

	// Connect to PostgreSQL.
	db, err := gorm.Open(postgres.Open(cfg.PostgresDSN), &gorm.Config{})
	if err != nil {
		logger.Fatal("failed to connect to postgres", zap.Error(err))
	}

	// Auto-migrate schema.
	if err := db.AutoMigrate(
		&model.Job{},
		&model.Execution{},
		&model.Worker{},
		&model.DAGPipeline{},
	); err != nil {
		logger.Fatal("failed to migrate schema", zap.Error(err))
	}

	// Connect to Redis.
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer redisClient.Close()

	// Initialize components.
	pgStore := store.NewPostgresStore(db)
	redisQueue := queue.NewRedisQueue(redisClient, logger)
	workerRegistry := worker.NewRegistry(logger)
	dagEngine := dag.New(logger)
	_ = dagEngine // Will be used for DAG pipelines.

	// Start metrics server.
	metrics.Serve(cfg.MetricsPort, logger)

	// Start worker registry reaper.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workerRegistry.StartReaper(ctx, 30*time.Second)

	// Leader election.
	le := election.New(cfg, etcdClient, logger)

	// Scheduler (only runs on leader).
	sched := scheduler.New(cfg, pgStore, redisQueue, logger)

	le.OnElected = func() {
		logger.Info("this node is now the leader, starting scheduler")
		sched.Start(ctx)
	}
	le.OnRevoked = func() {
		logger.Info("leadership lost, stopping scheduler")
		sched.Stop()
	}

	// Start leader election in background.
	go func() {
		if err := le.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("leader election failed", zap.Error(err))
		}
	}()

	// Dispatcher (runs on all nodes).
	disp := dispatcher.New(redisQueue, pgStore, workerRegistry, logger)
	disp.Start(ctx, 10) // 10 dispatch workers.

	// HTTP API server.
	jobHandler := handler.NewJobHandler(pgStore, logger)
	server := api.NewServer(jobHandler, le, workerRegistry, logger)

	// Graceful shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
		le.Stop()
		sched.Stop()
		disp.Stop()
	}()

	// Start HTTP server.
	if err := server.Run(cfg.HTTPAddr()); err != nil {
		logger.Fatal("HTTP server failed", zap.Error(err))
	}
}
