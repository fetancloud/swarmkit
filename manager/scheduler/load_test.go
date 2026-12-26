//go:build go1.25

package scheduler

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moby/swarmkit/v2/api"
	"github.com/moby/swarmkit/v2/manager/state/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests start with a full node and free its memory later, which makes no
// event.
func testMemoryRecovery(t *testing.T, task *api.Task, test func(s *store.MemoryStore, free func(), state func() api.TaskState)) {
	synctest.Test(t, func(t *testing.T) {
		s := store.NewMemoryStore(nil)
		defer s.Close()

		task.ID = "task"
		task.ServiceID = "service"
		task.DesiredState = api.TaskStateRunning
		task.Status.State = api.TaskStatePending
		require.NoError(t, s.Update(func(tx store.Tx) error {
			require.NoError(t, store.CreateService(tx, &api.Service{ID: "service"}))
			require.NoError(t, store.CreateNode(tx, &api.Node{
				ID:     "node",
				Status: api.NodeStatus{State: api.NodeStatus_READY},
			}))
			return store.CreateTask(tx, task)
		}))

		freed := make(chan struct{})
		scheduler := New(s)
		scheduler.NodeLoad = func(string) (NodeLoad, bool) {
			select {
			case <-freed:
				return NodeLoad{MemoryFree: 90, MemoryTotal: 100}, true
			default:
				return NodeLoad{MemoryFree: 1, MemoryTotal: 100}, true
			}
		}
		go scheduler.Run(context.Background())
		defer scheduler.Stop()

		state := func() (state api.TaskState) {
			synctest.Wait()
			s.View(func(tx store.ReadTx) {
				state = store.GetTask(tx, "task").Status.State
			})
			return state
		}
		time.Sleep(time.Second)
		require.Equal(t, api.TaskStatePending, state())

		test(s, func() { close(freed) }, state)
	})
}

func TestMemoryRecovery(t *testing.T) {
	for name, task := range map[string]func() *api.Task{
		"unassigned":  func() *api.Task { return &api.Task{} },
		"preassigned": func() *api.Task { return &api.Task{NodeID: "node"} },
	} {
		t.Run(name, func(t *testing.T) {
			testMemoryRecovery(t, task(), func(_ *store.MemoryStore, free func(), state func() api.TaskState) {
				free()
				time.Sleep(retryPeriod)
				assert.Equal(t, api.TaskStateAssigned, state())
			})
		})
		t.Run(name+" while collecting commits", func(t *testing.T) {
			testMemoryRecovery(t, task(), func(s *store.MemoryStore, free func(), state func() api.TaskState) {
				time.Sleep(retryPeriod - time.Second - time.Millisecond)
				require.NoError(t, s.Update(func(tx store.Tx) error {
					return store.CreateService(tx, &api.Service{ID: "other", Spec: api.ServiceSpec{
						Annotations: api.Annotations{Name: "other"},
					}})
				}))
				free()
				time.Sleep(time.Second)
				assert.Equal(t, api.TaskStateAssigned, state())
			})
		})
	}
}

func TestLoadIsReadOnlyToSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := store.NewMemoryStore(nil)
		defer s.Close()
		require.NoError(t, s.Update(func(tx store.Tx) error {
			return store.CreateNode(tx, &api.Node{ID: "node"})
		}))

		reads := 0
		scheduler := New(s)
		scheduler.NodeLoad = func(string) (NodeLoad, bool) {
			reads++
			return NodeLoad{}, false
		}
		go scheduler.Run(context.Background())
		defer scheduler.Stop()
		synctest.Wait()
		before := reads

		require.NoError(t, s.Update(func(tx store.Tx) error {
			return store.CreateService(tx, &api.Service{ID: "service"})
		}))
		time.Sleep(2 * retryPeriod)
		synctest.Wait()
		assert.Equal(t, before, reads)
	})
}
