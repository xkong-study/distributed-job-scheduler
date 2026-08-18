package config

import (
	"fmt"
	"os"
	"strconv"
)

// Config holds all runtime configuration sourced from environment variables.
type Config struct {
	// Identity
	NodeID   string
	Hostname string

	// Server
	HTTPPort int
	GRPCPort int

	// etcd
	EtcdEndpoints []string
	EtcdPrefix    string

	// Redis
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	// PostgreSQL
	PostgresDSN string

	// Scheduler
	TickIntervalMs   int
	MaxConcurrentJobs int

	// Observability
	MetricsPort int
	LogLevel    string
}

// Load reads configuration from environment with sensible defaults.
func Load() *Config {
	return &Config{
		NodeID:   getEnv("NODE_ID", "node-1"),
		Hostname: mustHostname(),

		HTTPPort: getEnvInt("HTTP_PORT", 8080),
		GRPCPort: getEnvInt("GRPC_PORT", 9090),

		EtcdEndpoints: []string{getEnv("ETCD_ENDPOINTS", "localhost:2379")},
		EtcdPrefix:    getEnv("ETCD_PREFIX", "/scheduler"),

		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvInt("REDIS_DB", 0),

		PostgresDSN: getEnv("POSTGRES_DSN", "host=localhost port=5432 user=scheduler password=scheduler dbname=scheduler sslmode=disable"),

		TickIntervalMs:    getEnvInt("TICK_INTERVAL_MS", 1000),
		MaxConcurrentJobs: getEnvInt("MAX_CONCURRENT_JOBS", 100),

		MetricsPort: getEnvInt("METRICS_PORT", 2112),
		LogLevel:    getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func mustHostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

func (c *Config) HTTPAddr() string { return fmt.Sprintf(":%d", c.HTTPPort) }
func (c *Config) GRPCAddr() string { return fmt.Sprintf(":%d", c.GRPCPort) }
