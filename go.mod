module github.com/xiangruikong/distributed-job-scheduler

go 1.22

require (
	github.com/gin-gonic/gin v1.9.1
	github.com/google/uuid v1.6.0
	github.com/prometheus/client_golang v1.19.0
	github.com/redis/go-redis/v9 v9.5.1
	github.com/robfig/cron/v3 v3.0.1
	github.com/stretchr/testify v1.9.0
	go.etcd.io/etcd/client/v3 v3.5.13
	go.uber.org/zap v1.27.0
	google.golang.org/grpc v1.63.2
	google.golang.org/protobuf v1.34.1
	gorm.io/driver/postgres v1.5.7
	gorm.io/gorm v1.25.10
)
