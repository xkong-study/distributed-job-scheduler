package election

import (
	"context"
	"sync"
	"time"

	"github.com/xiangruikong/distributed-job-scheduler/internal/config"
	"go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
)

// LeaderElector manages leader election via etcd sessions.
// Only the elected leader runs the scheduler tick loop; followers
// stay warm and retry election until they win.
type LeaderElector struct {
	cfg       *config.Config
	client    *clientv3.Client
	session   *concurrency.Session
	election  *concurrency.Election
	nodeID    string
	logger    *zap.Logger

	mu       sync.RWMutex
	isLeader bool
	stopCh   chan struct{}

	// OnElected is called when this node becomes leader.
	OnElected func()
	// OnRevoked is called when leadership is lost.
	OnRevoked func()
}

// New creates a LeaderElector backed by the given etcd client.
func New(cfg *config.Config, client *clientv3.Client, logger *zap.Logger) *LeaderElector {
	return &LeaderElector{
		cfg:    cfg,
		client: client,
		nodeID: cfg.NodeID,
		logger: logger.Named("election"),
		stopCh: make(chan struct{}),
	}
}

// Run blocks, campaigning for leadership in a loop.
// When elected, OnElected fires; if the session expires, OnRevoked fires
// and we re-campaign.
func (le *LeaderElector) Run(ctx context.Context) error {
	electKey := le.cfg.EtcdPrefix + "/leader"

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-le.stopCh:
			return nil
		default:
		}

		session, err := concurrency.NewSession(le.client, concurrency.WithTTL(15))
		if err != nil {
			le.logger.Error("failed to create etcd session", zap.Error(err))
			time.Sleep(3 * time.Second)
			continue
		}

		le.session = session
		le.election = concurrency.NewElection(session, electKey)

		le.logger.Info("campaigning for leadership", zap.String("node", le.nodeID))
		if err := le.election.Campaign(ctx, le.nodeID); err != nil {
			le.logger.Warn("campaign failed", zap.Error(err))
			session.Close()
			time.Sleep(3 * time.Second)
			continue
		}

		le.setLeader(true)
		le.logger.Info("elected as leader", zap.String("node", le.nodeID))
		if le.OnElected != nil {
			le.OnElected()
		}

		// Block until session is done (lease expired or revoked).
		select {
		case <-session.Done():
			le.setLeader(false)
			le.logger.Warn("leadership lost, re-campaigning")
			if le.OnRevoked != nil {
				le.OnRevoked()
			}
		case <-ctx.Done():
			le.setLeader(false)
			le.resign()
			return ctx.Err()
		case <-le.stopCh:
			le.setLeader(false)
			le.resign()
			return nil
		}
	}
}

// Stop signals the election loop to exit.
func (le *LeaderElector) Stop() {
	close(le.stopCh)
}

// IsLeader reports whether this node currently holds leadership.
func (le *LeaderElector) IsLeader() bool {
	le.mu.RLock()
	defer le.mu.RUnlock()
	return le.isLeader
}

func (le *LeaderElector) setLeader(v bool) {
	le.mu.Lock()
	le.isLeader = v
	le.mu.Unlock()
}

func (le *LeaderElector) resign() {
	if le.election != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = le.election.Resign(ctx)
	}
	if le.session != nil {
		le.session.Close()
	}
}
