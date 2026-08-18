package dag

import (
	"context"
	"errors"
	"sync"

	"github.com/xiangruikong/distributed-job-scheduler/internal/model"
	"go.uber.org/zap"
)

var (
	ErrCyclicDependency = errors.New("dag: cyclic dependency detected")
)

// Engine executes DAG pipelines with dependency tracking.
type Engine struct {
	logger *zap.Logger
}

// New creates a DAG engine.
func New(logger *zap.Logger) *Engine {
	return &Engine{logger: logger.Named("dag")}
}

// Execute runs a DAG pipeline, respecting node dependencies.
// Nodes with no dependencies run in parallel; dependent nodes wait.
func (e *Engine) Execute(ctx context.Context, nodes []model.DAGNode, runFunc func(ctx context.Context, nodeID string) error) error {
	if err := e.detectCycle(nodes); err != nil {
		return err
	}

	// Build adjacency and in-degree maps.
	graph := make(map[string][]string)    // node -> dependents
	inDegree := make(map[string]int)      // node -> count of unmet deps
	status := make(map[string]model.TaskStatus)

	for _, n := range nodes {
		status[n.ID] = model.TaskStatusPending
		inDegree[n.ID] = len(n.DependsOn)
		for _, dep := range n.DependsOn {
			graph[dep] = append(graph[dep], n.ID)
		}
	}

	// Start with nodes that have zero in-degree.
	var wg sync.WaitGroup
	readyCh := make(chan string, len(nodes))
	for id, deg := range inDegree {
		if deg == 0 {
			readyCh <- id
		}
	}

	completed := 0
	mu := sync.Mutex{}

	for completed < len(nodes) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case nodeID := <-readyCh:
			wg.Add(1)
			go func(id string) {
				defer wg.Done()
				e.logger.Info("executing DAG node", zap.String("node", id))
				err := runFunc(ctx, id)
				mu.Lock()
				if err != nil {
					status[id] = model.TaskStatusFailed
					e.logger.Error("DAG node failed", zap.String("node", id), zap.Error(err))
				} else {
					status[id] = model.TaskStatusSuccess
					completed++
					// Decrement in-degree for dependents.
					for _, dep := range graph[id] {
						inDegree[dep]--
						if inDegree[dep] == 0 {
							readyCh <- dep
						}
					}
				}
				mu.Unlock()
			}(nodeID)
		}
	}

	wg.Wait()
	e.logger.Info("DAG execution completed", zap.Int("nodes", completed))
	return nil
}

// detectCycle uses Kahn's algorithm to check for cycles.
func (e *Engine) detectCycle(nodes []model.DAGNode) error {
	inDegree := make(map[string]int)
	graph := make(map[string][]string)

	for _, n := range nodes {
		if _, ok := inDegree[n.ID]; !ok {
			inDegree[n.ID] = 0
		}
		for _, dep := range n.DependsOn {
			graph[dep] = append(graph[dep], n.ID)
			inDegree[n.ID]++
		}
	}

	var queue []string
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	visited := 0
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		visited++
		for _, dep := range graph[node] {
			inDegree[dep]--
			if inDegree[dep] == 0 {
				queue = append(queue, dep)
			}
		}
	}

	if visited != len(nodes) {
		return ErrCyclicDependency
	}
	return nil
}
