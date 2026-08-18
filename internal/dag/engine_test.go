package dag_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/xiangruikong/distributed-job-scheduler/internal/dag"
	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"go.uber.org/zap"
)

func TestDAGExecutesNodesInOrder(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := dag.New(logger)

	nodes := []model.DAGNode{
		{ID: "A", DependsOn: nil},
		{ID: "B", DependsOn: []string{"A"}},
		{ID: "C", DependsOn: []string{"A"}},
		{ID: "D", DependsOn: []string{"B", "C"}},
	}

	var mu sync.Mutex
	var order []string

	runFunc := func(ctx context.Context, nodeID string) error {
		mu.Lock()
		order = append(order, nodeID)
		mu.Unlock()
		return nil
	}

	err := engine.Execute(context.Background(), nodes, runFunc)
	assert.NoError(t, err)
	assert.Len(t, order, 4)

	// A must come first.
	assert.Equal(t, "A", order[0])
	// D must come last.
	assert.Equal(t, "D", order[3])
}

func TestDAGDetectsCycles(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := dag.New(logger)

	nodes := []model.DAGNode{
		{ID: "A", DependsOn: []string{"C"}},
		{ID: "B", DependsOn: []string{"A"}},
		{ID: "C", DependsOn: []string{"B"}},
	}

	runFunc := func(ctx context.Context, nodeID string) error {
		return nil
	}

	err := engine.Execute(context.Background(), nodes, runFunc)
	assert.Error(t, err)
	assert.Equal(t, dag.ErrCyclicDependency, err)
}

func TestDAGHandlesNodeFailure(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := dag.New(logger)

	nodes := []model.DAGNode{
		{ID: "A", DependsOn: nil},
		{ID: "B", DependsOn: []string{"A"}},
	}

	runFunc := func(ctx context.Context, nodeID string) error {
		if nodeID == "A" {
			return errors.New("node A failed")
		}
		return nil
	}

	err := engine.Execute(context.Background(), nodes, runFunc)
	// DAG should not return error, but node B should not execute.
	assert.NoError(t, err)
}

func TestDAGParallelExecution(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := dag.New(logger)

	// A, B, C have no dependencies and should run in parallel.
	nodes := []model.DAGNode{
		{ID: "A", DependsOn: nil},
		{ID: "B", DependsOn: nil},
		{ID: "C", DependsOn: nil},
	}

	var mu sync.Mutex
	executed := make(map[string]bool)

	runFunc := func(ctx context.Context, nodeID string) error {
		mu.Lock()
		executed[nodeID] = true
		mu.Unlock()
		return nil
	}

	err := engine.Execute(context.Background(), nodes, runFunc)
	assert.NoError(t, err)
	assert.Len(t, executed, 3)
	assert.True(t, executed["A"])
	assert.True(t, executed["B"])
	assert.True(t, executed["C"])
}
