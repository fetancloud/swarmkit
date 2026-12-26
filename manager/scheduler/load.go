package scheduler

import (
	"fmt"
	"time"

	"github.com/moby/swarmkit/v2/api"
)

const (
	// settleTime is how long a new task's memory is estimated, not measured.
	settleTime = 30 * time.Second
	// retryPeriod is needed because a change in load makes no event.
	retryPeriod = 5 * time.Second
	loadSteps   = 16
)

// NodeLoad is the measured load, which places tasks without reservations.
type NodeLoad struct {
	MemoryFree  int64 // for tasks, in bytes
	MemoryTotal int64
	CPU         float64 // share in use, from 0 to 1
}

// expectedMemory estimates what a task uses in the beginning.
func expectedMemory(t *api.Task) int64 {
	if t.Spec.Resources == nil || t.Spec.Resources.Limits == nil {
		return 0
	}
	return t.Spec.Resources.Limits.MemoryBytes / 4
}

// memoryFree leaves room for tasks that have just started.
func (nodeInfo *NodeInfo) memoryFree() int64 {
	free := nodeInfo.load.MemoryFree
	for id, since := range nodeInfo.starting {
		if time.Since(since) > settleTime {
			delete(nodeInfo.starting, id)
			continue
		}
		free -= expectedMemory(nodeInfo.Tasks[id])
	}
	return free
}

// busy is the load of the scarcer resource in steps. Unknown is the middle.
func (nodeInfo *NodeInfo) busy() int {
	if nodeInfo.load == nil {
		return loadSteps / 2
	}
	memory := 1 - float64(nodeInfo.memoryFree())/float64(nodeInfo.load.MemoryTotal)
	return int(max(memory, nodeInfo.load.CPU) * loadSteps)
}

func (s *Scheduler) updateLoads() {
	if s.NodeLoad == nil {
		return
	}
	for id, nodeInfo := range s.nodeSet.nodes {
		nodeInfo.load = nil
		if load, ok := s.NodeLoad(id); ok && load.MemoryTotal > 0 {
			nodeInfo.load = &load
		}
		s.nodeSet.nodes[id] = nodeInfo
	}
}

// MemoryFilter keeps a tenth of a node's memory free for its tasks to grow.
// Tasks that reserve memory are left to ResourceFilter.
type MemoryFilter struct {
	expected int64
}

// SetTask returns true when the filter is enabled for a given task.
func (f *MemoryFilter) SetTask(t *api.Task) bool {
	f.expected = expectedMemory(t)
	return taskReservations(t.Spec).MemoryBytes == 0
}

// Check returns true if the task can be scheduled into the given node.
func (f *MemoryFilter) Check(n *NodeInfo) bool {
	return n.load == nil || n.memoryFree()-f.expected >= n.load.MemoryTotal/10
}

// Explain returns an explanation of a failure.
func (f *MemoryFilter) Explain(nodes int) string {
	if nodes == 1 {
		return "too little free memory on 1 node"
	}
	return fmt.Sprintf("too little free memory on %d nodes", nodes)
}
