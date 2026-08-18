package election_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"github.com/xiangruikong/distributed-job-scheduler/internal/election"
	"go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

func TestLeaderElectionSingleNode(t *testing.T) {
	// This test requires a running etcd instance.
	// Skip if etcd is not available.
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Skip("etcd not available, skipping test")
	}
	defer client.Close()

	logger, _ := zap.NewDevelopment()
	cfg := &config.Config{
		NodeID:     "test-node-1",
		EtcdPrefix: "/scheduler-test",
	}

	le := election.New(cfg, client, logger)

	elected := make(chan bool, 1)
	le.OnElected = func() {
		elected <- true
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() {
		_ = le.Run(ctx)
	}()

	select {
	case <-elected:
		assert.True(t, le.IsLeader())
	case <-time.After(3 * time.Second):
		t.Fatal("failed to become leader within timeout")
	}

	le.Stop()
	time.Sleep(100 * time.Millisecond)
	assert.False(t, le.IsLeader())
}

func TestLeaderElectionFailover(t *testing.T) {
	// This test requires a running etcd instance.
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Skip("etcd not available, skipping test")
	}
	defer client.Close()

	logger, _ := zap.NewDevelopment()
	cfg1 := &config.Config{
		NodeID:     "test-node-1",
		EtcdPrefix: "/scheduler-failover-test",
	}
	cfg2 := &config.Config{
		NodeID:     "test-node-2",
		EtcdPrefix: "/scheduler-failover-test",
	}

	le1 := election.New(cfg1, client, logger)
	le2 := election.New(cfg2, client, logger)

	elected1 := make(chan bool, 1)
	elected2 := make(chan bool, 1)

	le1.OnElected = func() { elected1 <- true }
	le2.OnElected = func() { elected2 <- true }

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()

	// Node 1 becomes leader.
	go func() { _ = le1.Run(ctx1) }()

	select {
	case <-elected1:
		assert.True(t, le1.IsLeader())
	case <-time.After(3 * time.Second):
		t.Fatal("node 1 failed to become leader")
	}

	// Node 2 campaigns but waits.
	go func() { _ = le2.Run(ctx2) }()

	// Node 1 loses leadership.
	cancel1()
	le1.Stop()

	// Node 2 should become leader.
	select {
	case <-elected2:
		assert.True(t, le2.IsLeader())
	case <-time.After(5 * time.Second):
		t.Fatal("node 2 failed to become leader after failover")
	}

	le2.Stop()
}
