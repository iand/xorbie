package xorbie

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ipfs/go-libdht/kad/key/bitstr"
	"github.com/ipfs/go-libdht/kad/triert"
	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/kadtest"
	"github.com/iand/xorbie/internal/tiny"
	"github.com/iand/xorbie/keystore"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/publish"
)

func TestConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		require.NoError(t, cfg.Validate())
	})

	t.Run("logger not nil", func(t *testing.T) {
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		cfg.Logger = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("meter provider not nil", func(t *testing.T) {
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.MeterProvider = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("tracer provider not nil", func(t *testing.T) {
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.TracerProvider = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("replication factor greater than zero", func(t *testing.T) {
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.ReplicationFactor = 0
		require.Error(t, cfg.Validate())
	})

	limits := []struct {
		name      string
		batchSize int
		maxCloser int
		wantErr   bool
	}{
		{name: "limits derived", batchSize: 0, maxCloser: 0, wantErr: false},
		{name: "batch size negative", batchSize: -1, maxCloser: 0, wantErr: true},
		{name: "max closer negative", batchSize: 0, maxCloser: -1, wantErr: true},
		{name: "max closer equals derived batch size", batchSize: 0, maxCloser: 40, wantErr: false},
		{name: "max closer exceeds derived batch size", batchSize: 0, maxCloser: 41, wantErr: true},
		{name: "max closer below batch size", batchSize: 10, maxCloser: 5, wantErr: false},
		{name: "max closer exceeds batch size", batchSize: 10, maxCloser: 11, wantErr: true},
		{name: "derived max closer follows batch size", batchSize: 10, maxCloser: 0, wantErr: false},
	}
	for _, tc := range limits {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
			cfg.ReplicationFactor = 20
			cfg.AddNodesBatchSize = tc.batchSize
			cfg.MaxCloserNodes = tc.maxCloser
			if tc.wantErr {
				require.Error(t, cfg.Validate())
			} else {
				require.NoError(t, cfg.Validate())
			}
		})
	}
}

// recordingBehaviour records the events it is notified of and performs no work.
type recordingBehaviour struct {
	mu       sync.Mutex
	received []BehaviourEvent
}

func (r *recordingBehaviour) Ready() <-chan struct{} { return nil }

func (r *recordingBehaviour) Notify(ctx context.Context, ev BehaviourEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.received = append(r.received, ev)
}

func (r *recordingBehaviour) Perform(ctx context.Context) (BehaviourEvent, bool) { return nil, false }

// TestCoordinatorAddNodesBatches checks that AddNodes passes the nodes other than self to the
// routing behaviour in events of at most AddNodesBatchSize nodes.
func TestCoordinatorAddNodesBatches(t *testing.T) {
	self := tiny.NewNode(0)
	n1, n2, n3, n4, n5 := tiny.NewNode(1), tiny.NewNode(2), tiny.NewNode(3), tiny.NewNode(4), tiny.NewNode(5)

	testCases := []struct {
		name  string
		nodes []tiny.Node
		want  [][]tiny.Node
	}{
		{
			name:  "empty",
			nodes: []tiny.Node{},
			want:  nil,
		},
		{
			name:  "only self",
			nodes: []tiny.Node{self},
			want:  nil,
		},
		{
			name:  "one batch",
			nodes: []tiny.Node{n1, n2},
			want:  [][]tiny.Node{{n1, n2}},
		},
		{
			name:  "twice batch size plus one",
			nodes: []tiny.Node{n1, n2, n3, n4, n5},
			want:  [][]tiny.Node{{n1, n2}, {n3, n4}, {n5}},
		},
		{
			name:  "self removed before batching",
			nodes: []tiny.Node{n1, self, n2, n3},
			want:  [][]tiny.Node{{n1, n2}, {n3}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
			cfg.AddNodesBatchSize = 2
			tele, err := NewTelemetry(cfg.MeterProvider, cfg.TracerProvider)
			require.NoError(t, err)

			rec := &recordingBehaviour{}
			c := &Coordinator[tiny.Key, tiny.Node, tiny.Message]{
				self:             self,
				cfg:              *cfg,
				tele:             tele,
				routingBehaviour: rec,
			}

			require.NoError(t, c.AddNodes(ctx, tc.nodes))

			var got [][]tiny.Node
			for _, ev := range rec.received {
				add, ok := ev.(*EventAddNodes[tiny.Key, tiny.Node])
				require.True(t, ok, "unexpected event %T", ev)
				got = append(got, add.NodeIDs)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// TestCoordinatorResolvesAddNodesLimits checks that NewCoordinator derives zero limits from
// the replication factor and passes the closer node limit to the network configuration.
func TestCoordinatorResolvesAddNodesLimits(t *testing.T) {
	testCases := []struct {
		name          string
		batchSize     int
		maxCloser     int
		wantBatchSize int
		wantMaxCloser int
	}{
		{name: "both derived", batchSize: 0, maxCloser: 0, wantBatchSize: 8, wantMaxCloser: 8},
		{name: "max closer derived from batch size", batchSize: 6, maxCloser: 0, wantBatchSize: 6, wantMaxCloser: 6},
		{name: "both set", batchSize: 6, maxCloser: 5, wantBatchSize: 6, wantMaxCloser: 5},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, nodes, err := linearTopology(2)
			require.NoError(t, err)

			cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
			cfg.ReplicationFactor = 4
			cfg.AddNodesBatchSize = tc.batchSize
			cfg.MaxCloserNodes = tc.maxCloser

			c, err := NewCoordinator[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, &promptRouter{}, nodes[0].RoutingTable, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { c.Close() })

			require.Equal(t, tc.wantBatchSize, c.cfg.AddNodesBatchSize)
			require.Equal(t, tc.wantMaxCloser, c.cfg.MaxCloserNodes)
			require.Equal(t, tc.wantMaxCloser, c.networkDispatcher.cfg.MaxCloserNodes)
		})
	}
}

func TestExhaustiveQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		// A (ids[0]) is looking for D (ids[3])
		// A will first ask B, B will reply with C's address (and A's address)
		// A will then ask C, C will reply with D's address (and B's address)
		self := nodes[0].NodeID
		c, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		target := nodes[3].NodeID.Key()

		visited := make(map[string]int)

		// Record the nodes as they are visited
		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			visited[id.String()]++
			return nil
		}

		// Run a query to find the value
		_, _, err = c.QueryClosest(ctx, target, qfn, &QueryOptions{NumResults: 20})
		require.NoError(t, err)

		require.Equal(t, 3, len(visited))
		require.Contains(t, visited, nodes[1].NodeID.String())
		require.Contains(t, visited, nodes[2].NodeID.String())
		require.Contains(t, visited, nodes[3].NodeID.String())
	})
}

// TestQueryReturnsClosestNodes checks that a query which runs to exhaustion hands its
// caller the closest nodes it found. The notifier closes the progress channel before it
// sends the terminal event, so a caller selecting on both can be woken by the close and
// return before the terminal event arrives.
func TestQueryReturnsClosestNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		self := nodes[0].NodeID
		c, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}

		closest, stats, err := c.QueryClosest(ctx, nodes[3].NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
		require.NoError(t, err)
		require.True(t, stats.Exhausted)
		require.NotEmpty(t, closest)
	})
}

// TestQueryClosestWithNilQueryFunc checks that a caller wanting only the closest nodes may omit
// the query function.
func TestQueryClosestWithNilQueryFunc(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		self := nodes[0].NodeID
		c, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		closest, stats, err := c.QueryClosest(ctx, nodes[3].NodeID.Key(), nil, &QueryOptions{NumResults: 20})
		require.NoError(t, err)
		require.True(t, stats.Exhausted)
		require.NotEmpty(t, closest)
	})
}

// TestQueryMessageWithNilQueryFunc checks that a caller wanting only the closest nodes may omit
// the query function.
func TestQueryMessageWithNilQueryFunc(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		self := nodes[0].NodeID
		c, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		msg := tiny.Message{Content: "find this", TargetKey: nodes[3].NodeID.Key()}
		closest, stats, err := c.QueryMessage(ctx, msg, nil, &QueryOptions{NumResults: 20})
		require.NoError(t, err)
		require.True(t, stats.Exhausted)
		require.NotEmpty(t, closest)
	})
}

func TestRoutingUpdatedEventEmittedForCloserNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		// A (ids[0]) is looking for D (ids[3])
		// A will first ask B, B will reply with C's address (and A's address)
		// A will then ask C, C will reply with D's address (and B's address)
		self := nodes[0].NodeID
		c, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
		c.SetRoutingNotifier(rn)
		require.NoError(t, c.Start())

		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}

		// Run a query to find the value
		target := nodes[3].NodeID.Key()
		_, _, err = c.QueryClosest(ctx, target, qfn, &QueryOptions{NumResults: 20})
		require.NoError(t, err)

		// the query run by the dht should have received a response from nodes[1] with closer nodes
		// nodes[0] and nodes[2] which should trigger a routing table update since nodes[2] was
		// not in the dht's routing table.
		// the query then continues and should have received a response from nodes[2] with closer nodes
		// nodes[1] and nodes[3] which should trigger a routing table update since nodes[3] was
		// not in the dht's routing table.

		// no EventRoutingUpdated is sent for the self node

		// wait for the coordinator to finish dispatching the events emitted by the query
		synctest.Wait()

		// the order in which these events are emitted may vary depending on the
		// order in which the coordinator drained its behaviours
		ev1, err := rn.Expect(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{})
		require.NoError(t, err)
		tev1 := ev1.(*EventRoutingUpdated[tiny.Key, tiny.Node])

		ev2, err := rn.Expect(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{})
		require.NoError(t, err)
		tev2 := ev2.(*EventRoutingUpdated[tiny.Key, tiny.Node])

		if tev1.NodeID.Equal(nodes[2].NodeID) {
			require.Equal(t, nodes[3].NodeID, tev2.NodeID)
		} else if tev2.NodeID.Equal(nodes[2].NodeID) {
			require.Equal(t, nodes[3].NodeID, tev1.NodeID)
		} else {
			require.Failf(t, "did not see routing updated event for %s", nodes[2].NodeID.String())
		}
	})
}

func TestBootstrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Routing.BootstrapPeers = []tiny.Node{nodes[1].NodeID}

		// the routing table starts with one node, which would start a bootstrap on its own;
		// this test covers the bootstrap started by the Bootstrap call below
		ccfg.Routing.BootstrapMinimumPopulation = 0

		self := nodes[0].NodeID
		d, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, d.Close()) })

		rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
		d.SetRoutingNotifier(rn)
		require.NoError(t, d.Start())

		err = d.Bootstrap(ctx)
		require.NoError(t, err)

		// bootstrap runs in the background, wait for the coordinator to settle
		synctest.Wait()

		// the query run by the dht should have completed
		ev, err := rn.Expect(ctx, &EventBootstrapFinished{})
		require.NoError(t, err)

		require.IsType(t, &EventBootstrapFinished{}, ev)
		tevf := ev.(*EventBootstrapFinished)
		require.Equal(t, 3, tevf.Stats.Requests)
		require.Equal(t, 3, tevf.Stats.Success)
		require.Equal(t, 0, tevf.Stats.Failure)

		_, err = rn.Expect(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{})
		require.NoError(t, err)

		_, err = rn.Expect(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{})
		require.NoError(t, err)

		// coordinator will have node1 in its routing table
		require.True(t, d.IsRoutable(ctx, nodes[1].NodeID))

		// coordinator should now have node2 in its routing table
		require.True(t, d.IsRoutable(ctx, nodes[2].NodeID))

		// coordinator should now have node3 in its routing table
		require.True(t, d.IsRoutable(ctx, nodes[3].NodeID))
	})
}

// TestCoordinatorStart checks that a coordinator does no work until Start is called, and that
// Start and Close may be called in any order.
func TestCoordinatorStart(t *testing.T) {
	// newCoordinator returns a coordinator for the first of four nodes in a chain, whose
	// routing table holds one node, so it bootstraps on its own once started
	newCoordinator := func(t *testing.T, rtr coordt.Router[tiny.Key, tiny.Node, tiny.Message]) (*Coordinator[tiny.Key, tiny.Node, tiny.Message], []*testPeer) {
		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Routing.BootstrapPeers = []tiny.Node{nodes[1].NodeID}
		if rtr == nil {
			rtr = nodes[0].Router
		}
		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		return c, nodes
	}

	t.Run("notifier set before start receives every update", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, nil)

			rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
			c.SetRoutingNotifier(rn)
			require.NoError(t, c.Start())
			synctest.Wait()

			_, err := rn.ExpectRoutingUpdated(ctx, nodes[2].NodeID)
			require.NoError(t, err)
			_, err = rn.ExpectRoutingUpdated(ctx, nodes[3].NodeID)
			require.NoError(t, err)
		})
	})

	t.Run("no work before start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rtr := &silentRouter{}
			newCoordinator(t, rtr)

			time.Sleep(time.Hour)
			synctest.Wait()
			require.Empty(t, rtr.contacts())
		})
	})

	t.Run("query called before start completes after start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, nil)

			done := make(chan error, 1)
			go func() {
				_, _, err := c.QueryClosest(ctx, nodes[3].NodeID.Key(), nil, &QueryOptions{NumResults: 2})
				done <- err
			}()
			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("query finished before start: %v", err)
			default:
			}

			require.NoError(t, c.Start())
			require.NoError(t, <-done)
		})
	})

	t.Run("second start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, nil)

			require.NoError(t, c.Start())
			require.ErrorIs(t, c.Start(), ErrAlreadyStarted)

			_, _, err := c.QueryClosest(ctx, nodes[3].NodeID.Key(), nil, &QueryOptions{NumResults: 2})
			require.NoError(t, err)
		})
	})

	t.Run("close without start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, nil)

			done := make(chan error, 1)
			go func() {
				_, _, err := c.QueryClosest(ctx, nodes[3].NodeID.Key(), nil, nil)
				done <- err
			}()
			synctest.Wait()

			require.NoError(t, c.Close())
			require.ErrorIs(t, <-done, ErrClosed)
		})
	})

	t.Run("start after close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rtr := &silentRouter{}
			c, _ := newCoordinator(t, rtr)

			require.NoError(t, c.Close())
			require.ErrorIs(t, c.Start(), ErrClosed)

			time.Sleep(time.Hour)
			synctest.Wait()
			require.Empty(t, rtr.contacts())
		})
	})
}

func TestIncludeNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		candidate := nodes[len(nodes)-1].NodeID // not in nodes[0] routing table

		self := nodes[0].NodeID
		d, err := NewCoordinator(self, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, d.Close()) })

		rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
		d.SetRoutingNotifier(rn)
		require.NoError(t, d.Start())

		// the routing table should not contain the node yet
		require.False(t, d.IsRoutable(ctx, candidate))

		// inject a new node
		err = d.AddNodes(ctx, []tiny.Node{candidate})
		require.NoError(t, err)

		// the include state machine runs in the background, wait for it to finish
		synctest.Wait()

		ev, err := rn.Expect(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{})
		require.NoError(t, err)

		tev := ev.(*EventRoutingUpdated[tiny.Key, tiny.Node])
		require.Equal(t, candidate, tev.NodeID)

		// the routing table should now contain the node
		require.True(t, d.IsRoutable(ctx, candidate))
	})
}

// silentRouter accepts requests but never answers them, blocking each caller until the
// request context is cancelled. It records the peers it was asked to contact.
type silentRouter struct {
	mu        sync.Mutex
	contacted []tiny.Node
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*silentRouter)(nil)

func (r *silentRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	r.record(to)
	<-ctx.Done()
	return tiny.Message{}, ctx.Err()
}

func (r *silentRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	r.record(to)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (r *silentRouter) record(to tiny.Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.contacted = append(r.contacted, to)
}

func (r *silentRouter) contacts() []tiny.Node {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.contacted)
}

// TestCoordinatorTimesOutIdleQuery checks that a query whose only node never answers is
// ended by its request timeout rather than left waiting for a response.
func TestCoordinatorTimesOutIdleQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Query.RequestTimeout = 2 * time.Second
		ccfg.Query.Timeout = 4 * time.Second

		rtr := &silentRouter{}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}

		start := time.Now()
		_, _, err = c.QueryClosest(ctx, nodes[1].NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
		require.NoError(t, err)

		require.Equal(t, []tiny.Node{nodes[1].NodeID}, rtr.contacts())

		if elapsed := time.Since(start); elapsed < ccfg.Query.RequestTimeout {
			t.Errorf("query ended after %s, want at least %s", elapsed, ccfg.Query.RequestTimeout)
		}
	})
}

// TestCoordinatorCancelledQueryFreesItsSlot checks that a query whose caller stops waiting is
// stopped, so the next query can start without waiting for the first to time out.
func TestCoordinatorCancelledQueryFreesItsSlot(t *testing.T) {
	testCases := []struct {
		name  string
		query func(ctx context.Context, c *Coordinator[tiny.Key, tiny.Node, tiny.Message], target tiny.Key) error
	}{
		{
			name: "closest",
			query: func(ctx context.Context, c *Coordinator[tiny.Key, tiny.Node, tiny.Message], target tiny.Key) error {
				_, _, err := c.QueryClosest(ctx, target, nil, &QueryOptions{NumResults: 20})
				return err
			},
		},
		{
			name: "message",
			query: func(ctx context.Context, c *Coordinator[tiny.Key, tiny.Node, tiny.Message], target tiny.Key) error {
				_, _, err := c.QueryMessage(ctx, tiny.Message{Content: "find", TargetKey: target}, nil, &QueryOptions{NumResults: 20})
				return err
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := kadtest.CtxBubble(t)

				_, nodes, err := linearTopology(3)
				require.NoError(t, err)

				// a node handler sends one request at a time, so each query is aimed at a node
				// of its own and cannot be held up behind the other's request
				rt, err := triert.New(nodes[0].NodeID, nil)
				require.NoError(t, err)
				require.True(t, rt.AddNode(nodes[1].NodeID))
				require.True(t, rt.AddNode(nodes[2].NodeID))

				ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

				// one query at a time, so a query that is never stopped holds up the next, and
				// one request per query, so each contacts only the node nearest its target
				ccfg.Query.Concurrency = 1
				ccfg.Query.RequestConcurrency = 1

				rtr := &silentRouter{}

				c, err := NewCoordinator(nodes[0].NodeID, rtr, rt, ccfg)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.NoError(t, c.Start())

				// the first query sends its one request and waits on it
				firstCtx, cancelFirst := context.WithCancel(ctx)
				firstErr := make(chan error, 1)
				go func() { firstErr <- tc.query(firstCtx, c, nodes[1].NodeID.Key()) }()
				synctest.Wait()
				require.Equal(t, []tiny.Node{nodes[1].NodeID}, rtr.contacts())

				// the caller's context is cancelled
				cancelFirst()
				require.ErrorIs(t, <-firstErr, context.Canceled)

				// the second query is sent at once rather than after the first times out
				secondCtx, cancelSecond := context.WithCancel(ctx)
				defer cancelSecond()
				go func() { _ = tc.query(secondCtx, c, nodes[2].NodeID.Key()) }()
				synctest.Wait()
				require.Equal(t, []tiny.Node{nodes[1].NodeID, nodes[2].NodeID}, rtr.contacts())
			})
		})
	}
}

// TestCoordinatorCloseWaitsForRequests checks that Close returns only once a request that is
// part way through being sent has left the router.
func TestCoordinatorCloseWaitsForRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		rtr := newSlowExitRouter()
		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, nil)
		require.NoError(t, err)
		require.NoError(t, c.Start())

		errc := make(chan error, 1)
		go func() {
			_, _, err := c.QueryClosest(context.Background(), nodes[1].NodeID.Key(), nil, &QueryOptions{NumResults: 20})
			errc <- err
		}()
		<-rtr.entered

		require.NoError(t, c.Close())
		require.True(t, rtr.returned.Load(), "Close returned while a request was still in the router")
		require.ErrorIs(t, <-errc, ErrClosed)
	})
}

// TestCoordinatorCloseEndsRunningOperations checks that an operation waiting when the
// coordinator closes returns ErrClosed, even when its own context never ends.
func TestCoordinatorCloseEndsRunningOperations(t *testing.T) {
	testCases := []struct {
		name string
		op   func(c *Coordinator[tiny.Key, tiny.Node, tiny.Message], nodes []*testPeer) error
	}{
		{
			name: "query",
			op: func(c *Coordinator[tiny.Key, tiny.Node, tiny.Message], nodes []*testPeer) error {
				_, _, err := c.QueryClosest(context.Background(), nodes[1].NodeID.Key(), nil, &QueryOptions{NumResults: 20})
				return err
			},
		},
		{
			name: "publish",
			op: func(c *Coordinator[tiny.Key, tiny.Node, tiny.Message], nodes []*testPeer) error {
				msg := tiny.Message{Content: "store this", TargetKey: nodes[1].NodeID.Key()}
				_, err := c.PublishStatic(context.Background(), msg, []tiny.Node{nodes[1].NodeID}, 1)
				return err
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, nodes, err := linearTopology(2)
				require.NoError(t, err)

				rtr := &silentRouter{}

				c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, nil)
				require.NoError(t, err)
				require.NoError(t, c.Start())

				// the operation sends its request and waits on a node that never answers
				errc := make(chan error, 1)
				go func() { errc <- tc.op(c, nodes) }()
				synctest.Wait()
				require.Len(t, rtr.contacts(), 1)

				require.NoError(t, c.Close())
				require.ErrorIs(t, <-errc, ErrClosed)
			})
		})
	}
}

// TestCoordinatorOperationsAfterClose checks that an operation started after the coordinator
// has closed returns ErrClosed at once rather than waiting on an event loop that has gone.
func TestCoordinatorOperationsAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, nil)
		require.NoError(t, err)
		require.NoError(t, c.Start())
		require.NoError(t, c.Close())

		// closing again is harmless
		require.NoError(t, c.Close())

		ctx := context.Background()
		target := nodes[1].NodeID.Key()
		msg := tiny.Message{Content: "store this", TargetKey: target}

		_, _, err = c.QueryClosest(ctx, target, nil, &QueryOptions{NumResults: 20})
		require.ErrorIs(t, err, ErrClosed)

		_, _, err = c.QueryMessage(ctx, msg, nil, &QueryOptions{NumResults: 20})
		require.ErrorIs(t, err, ErrClosed)

		_, err = c.PublishStatic(ctx, msg, []tiny.Node{nodes[1].NodeID}, 1)
		require.ErrorIs(t, err, ErrClosed)

		_, err = c.PublishFollowUp(ctx, msg)
		require.ErrorIs(t, err, ErrClosed)

		_, err = c.Publish(ctx, msg)
		require.ErrorIs(t, err, ErrClosed)
	})
}

// TestCoordinatorCancelledPublishFreesItsSlot checks that a publish whose caller stops waiting is
// stopped, so a publish held behind it starts without waiting for it to time out.
func TestCoordinatorCancelledPublishFreesItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(5)
		require.NoError(t, err)

		rtr := &silentRouter{}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		msg := tiny.Message{Content: "store this", TargetKey: nodes[4].NodeID.Key()}

		// fill every active publish slot with a publish to a node that never answers
		active := publish.DefaultPoolConfig().Concurrency
		require.Less(t, active, len(nodes)-1)

		heldCtx, cancelHeld := context.WithCancel(ctx)
		heldErrs := make(chan error, active)
		for i := range active {
			to := nodes[i+1].NodeID
			go func() {
				_, err := c.PublishStatic(heldCtx, msg, []tiny.Node{to}, 1)
				heldErrs <- err
			}()
		}
		synctest.Wait()
		require.Len(t, rtr.contacts(), active)

		// their callers' contexts are cancelled
		cancelHeld()
		for range active {
			require.ErrorIs(t, <-heldErrs, context.Canceled)
		}

		// the next publish is started at once rather than after the others time out
		nextCtx, cancelNext := context.WithCancel(ctx)
		defer cancelNext()
		go func() { _, _ = c.PublishStatic(nextCtx, msg, []tiny.Node{nodes[len(nodes)-1].NodeID}, 1) }()
		synctest.Wait()
		require.Len(t, rtr.contacts(), active+1)
	})
}

// TestCoordinatorPublishPoolConcurrency checks that the coordinator runs no more publishes at once
// than PublishConfig.PoolConcurrency allows.
func TestCoordinatorPublishPoolConcurrency(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprintf("concurrency=%d", concurrency), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := kadtest.CtxBubble(t)

				_, nodes, err := linearTopology(5)
				require.NoError(t, err)

				ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
				ccfg.Publish.PoolConcurrency = concurrency

				rtr := &silentRouter{}
				c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.NoError(t, c.Start())

				// four publishes, each to a different node that never answers
				msg := tiny.Message{Content: "store this", TargetKey: nodes[4].NodeID.Key()}
				for _, n := range nodes[1:] {
					go func() { _, _ = c.PublishStatic(ctx, msg, []tiny.Node{n.NodeID}, 1) }()
				}
				synctest.Wait()
				require.Len(t, rtr.contacts(), concurrency)
			})
		})
	}
}

// TestCoordinatorPublishFollowUpRequestConcurrency checks that a follow up publish sends no more
// lookup requests at once than PublishConfig.FollowUpRequestConcurrency allows.
func TestCoordinatorPublishFollowUpRequestConcurrency(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprintf("concurrency=%d", concurrency), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := kadtest.CtxBubble(t)

				self := tiny.NewNode(0)
				rt, err := triert.New(self, nil)
				require.NoError(t, err)
				for k := range tiny.Key(4) {
					require.True(t, rt.AddNode(tiny.NewNode(k+1)))
				}

				ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
				ccfg.Publish.FollowUpRequestConcurrency = concurrency

				rtr := &silentRouter{}
				c, err := NewCoordinator(self, rtr, rt, ccfg)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.NoError(t, c.Start())

				// the lookup starts from the four nodes in the table, none of which answers
				msg := tiny.Message{Content: "store this", TargetKey: tiny.Key(8)}
				go func() { _, _ = c.PublishFollowUp(ctx, msg) }()
				synctest.Wait()
				require.Len(t, rtr.contacts(), concurrency)
			})
		})
	}
}

// TestCoordinatorQueryRequestConcurrency checks that QueryClosest and QueryMessage send as many
// requests at once as QueryOptions.RequestConcurrency allows, and the configured
// QueryConfig.RequestConcurrency when the options are nil or leave it zero.
func TestCoordinatorQueryRequestConcurrency(t *testing.T) {
	testCases := []struct {
		name    string
		message bool
		opts    *QueryOptions
		want    int
	}{
		{name: "closest nil options", opts: nil, want: 3},
		{name: "closest zero request concurrency", opts: &QueryOptions{}, want: 3},
		{name: "closest request concurrency 5", opts: &QueryOptions{RequestConcurrency: 5}, want: 5},
		{name: "closest request concurrency 1", opts: &QueryOptions{RequestConcurrency: 1}, want: 1},
		{name: "message nil options", message: true, opts: nil, want: 3},
		{name: "message request concurrency 5", message: true, opts: &QueryOptions{RequestConcurrency: 5}, want: 5},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := kadtest.CtxBubble(t)

				self := tiny.NewNode(0)
				rt, err := triert.New(self, nil)
				require.NoError(t, err)
				for k := range tiny.Key(8) {
					require.True(t, rt.AddNode(tiny.NewNode(k+1)))
				}

				ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
				ccfg.Query.RequestConcurrency = 3

				rtr := &silentRouter{}
				c, err := NewCoordinator(self, rtr, rt, ccfg)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.NoError(t, c.Start())

				// none of the eight nodes in the table answers, so every request the query may
				// send at once stays awaiting a response
				target := tiny.Key(16)
				if tc.message {
					go func() {
						_, _, _ = c.QueryMessage(ctx, tiny.Message{Content: "find", TargetKey: target}, nil, tc.opts)
					}()
				} else {
					go func() { _, _, _ = c.QueryClosest(ctx, target, nil, tc.opts) }()
				}
				synctest.Wait()
				require.Len(t, rtr.contacts(), tc.want)
			})
		})
	}
}

// TestCoordinatorQueryOptionsNegative checks that a query given a negative field in its options
// returns an error and does not send a request.
func TestCoordinatorQueryOptionsNegative(t *testing.T) {
	testCases := []struct {
		name    string
		message bool
		opts    *QueryOptions
	}{
		{name: "closest request concurrency", opts: &QueryOptions{RequestConcurrency: -1}},
		{name: "closest num results", opts: &QueryOptions{NumResults: -1}},
		{name: "message request concurrency", message: true, opts: &QueryOptions{RequestConcurrency: -1}},
		{name: "message num results", message: true, opts: &QueryOptions{NumResults: -1}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := kadtest.CtxBubble(t)

				self := tiny.NewNode(0)
				rt, err := triert.New(self, nil)
				require.NoError(t, err)
				for k := range tiny.Key(4) {
					require.True(t, rt.AddNode(tiny.NewNode(k+1)))
				}

				rtr := &silentRouter{}
				c, err := NewCoordinator(self, rtr, rt, DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.NoError(t, c.Start())

				target := tiny.Key(16)
				if tc.message {
					_, _, err = c.QueryMessage(ctx, tiny.Message{Content: "find", TargetKey: target}, nil, tc.opts)
				} else {
					_, _, err = c.QueryClosest(ctx, target, nil, tc.opts)
				}
				require.Error(t, err)
				synctest.Wait()
				require.Empty(t, rtr.contacts())
			})
		})
	}
}

// TestCoordinatorExploresOnSchedule checks that a coordinator that is told to do nothing
// still explores its routing table when the first cpl in its schedule falls due.
func TestCoordinatorExploresOnSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Routing.EnableExplore = true
		ccfg.Routing.ExploreCplFunc = tiny.NodeWithCpl
		ccfg.Routing.ExploreInterval = 2 * time.Second

		// a cpl must fall inside the key, and a tiny key is 8 bits wide
		ccfg.Routing.ExploreMaximumCpl = tiny.Key(0).BitLen() - 1

		rtr := &silentRouter{}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// no query or bootstrap is started, so any request the router sees must come from
		// an explore of the routing table
		require.Empty(t, rtr.contacts())

		time.Sleep(2 * ccfg.Routing.ExploreInterval)
		synctest.Wait()

		require.Equal(t, []tiny.Node{nodes[1].NodeID}, rtr.contacts())
	})
}

// TestCoordinatorBootstrapTimesOut checks that a bootstrap whose seed node never answers
// ends with a timeout error rather than ending silently.
func TestCoordinatorBootstrapTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Routing.BootstrapPeers = []tiny.Node{nodes[1].NodeID}

		// the bootstrap must give up before the request it is waiting on does, otherwise
		// the query ends by running out of nodes rather than out of time
		ccfg.Routing.BootstrapTimeout = 2 * time.Second
		ccfg.Routing.BootstrapRequestTimeout = time.Minute

		rtr := &silentRouter{}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
		c.SetRoutingNotifier(rn)
		require.NoError(t, c.Start())

		err = c.Bootstrap(ctx)
		require.NoError(t, err)

		ev, err := rn.Expect(ctx, &EventBootstrapFinished{})
		require.NoError(t, err)
		require.ErrorIs(t, ev.(*EventBootstrapFinished).Err, coordt.ErrQueryTimeout)
	})
}

// TestCoordinatorBootstrapsWhenRoutingTableEmpty checks that a coordinator whose routing
// table holds no nodes bootstraps from its configured peers without being asked to.
func TestCoordinatorBootstrapsWhenRoutingTableEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		// a routing table of the coordinator's own, holding no nodes
		rt, err := triert.New(nodes[0].NodeID, nil)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Routing.BootstrapPeers = []tiny.Node{nodes[1].NodeID}

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, rt, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// nothing asks for a bootstrap, the empty routing table is the only prompt
		synctest.Wait()

		require.NotEmpty(t, rt.NearestNodes(nodes[0].NodeID.Key(), 20))
	})
}

// stallRouter answers for every peer but one, which it accepts requests for and never
// answers, blocking the caller until the request context is cancelled.
type countingRouter struct {
	coordt.Router[tiny.Key, tiny.Node, tiny.Message]
	mu       sync.Mutex
	requests int
}

func (r *countingRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	r.add()
	return r.Router.SendMessage(ctx, to, req, deadline)
}

func (r *countingRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	r.add()
	return r.Router.GetClosestNodes(ctx, to, target, deadline)
}

func (r *countingRouter) add() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests++
}

func (r *countingRouter) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests
}

type stallRouter struct {
	coordt.Router[tiny.Key, tiny.Node, tiny.Message]
	stall tiny.Node
}

func (r *stallRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	if to.Equal(r.stall) {
		<-ctx.Done()
		return tiny.Message{}, ctx.Err()
	}
	return r.Router.SendMessage(ctx, to, req, deadline)
}

func (r *stallRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	if to.Equal(r.stall) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.Router.GetClosestNodes(ctx, to, target, deadline)
}

// TestCoordinatorContinuesWhenPeerStalls checks that concurrent queries all finish when
// one of the peers they contact accepts requests and never answers. The requests that peer
// has no room for are dropped, so the event loop is never left waiting on it.
func TestCoordinatorContinuesWhenPeerStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		rt, err := triert.New(nodes[0].NodeID, nil)
		require.NoError(t, err)
		for _, n := range nodes[1:] {
			require.True(t, rt.AddNode(n.NodeID))
		}

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		// one slot per peer, so the queries beyond the first to reach the stalled peer
		// have to be dropped rather than queued behind it
		ccfg.Network.NodeCapacity = 1

		// the query that does reach the stalled peer ends when its request runs out of
		// time, so that has to fall inside the test's own deadline
		ccfg.Query.RequestTimeout = 2 * time.Second

		rtr := &stallRouter{Router: nodes[0].Router, stall: nodes[1].NodeID}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, rt, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}

		var wg sync.WaitGroup
		for _, n := range nodes[1:] {
			wg.Go(func() {
				_, _, err := c.QueryClosest(ctx, n.NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
				require.NoError(t, err)
			})
		}
		wg.Wait()
	})
}

// gateRouter holds every request to one node until gate is closed.
type gateRouter struct {
	coordt.Router[tiny.Key, tiny.Node, tiny.Message]
	held tiny.Node
	gate chan struct{}
}

func (r *gateRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	if to.Equal(r.held) {
		<-r.gate
	}
	return r.Router.SendMessage(ctx, to, req, deadline)
}

func (r *gateRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	if to.Equal(r.held) {
		<-r.gate
	}
	return r.Router.GetClosestNodes(ctx, to, target, deadline)
}

// TestCoordinatorQueryWaitsForDroppedRequest checks that a query whose request to a node is
// dropped because the node has no free capacity asks that node again once capacity is freed,
// instead of treating the node as failed.
func TestCoordinatorQueryWaitsForDroppedRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		target := nodes[3].NodeID

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.Network.NodeCapacity = 1

		rtr := &gateRouter{Router: nodes[0].Router, held: target, gate: make(chan struct{})}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// occupy the target's only slot so the query's request to it is dropped
		c.networkDispatcher.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "occupy",
			To:         target,
			Target:     target.Key(),
			Deadline:   time.Now().Add(time.Hour),
			Notify:     NotifyFunc[BehaviourEvent](func(context.Context, BehaviourEvent) {}),
		})

		var mu sync.Mutex
		visited := false
		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			if id.Equal(target) {
				mu.Lock()
				visited = true
				mu.Unlock()
			}
			return nil
		}

		done := make(chan error, 1)
		go func() {
			_, _, err := c.QueryClosest(ctx, target.Key(), qfn, &QueryOptions{NumResults: 20})
			done <- err
		}()

		// the query has reached the target and found it full
		synctest.Wait()

		// free the target's slot
		close(rtr.gate)

		require.NoError(t, <-done)
		mu.Lock()
		defer mu.Unlock()
		require.True(t, visited, "query did not ask the node whose request was dropped")
	})
}

// TestCoordinatorPublishOptimisticNeedsAnEstimate checks that an optimistic publish started
// before the coordinator can estimate the size of the network is refused, and refused in a way
// the caller can tell apart from any other failure so that it can fall back to another strategy.
func TestCoordinatorPublishOptimisticNeedsAnEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// nothing has been looked up, so the estimator has nothing to work from
		_, err = c.NetworkSize()
		require.ErrorIs(t, err, netsize.ErrNotEnoughData)

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		_, err = c.PublishOptimistic(ctx, msg)
		require.ErrorIs(t, err, netsize.ErrNotEnoughData)
	})
}

// TestCoordinatorPublishOptimisticOnceAnEstimateExists checks that an optimistic publish runs
// once the coordinator has an estimate to work from, and that it takes its replication factor and
// certainties from the coordinator's configuration rather than from the caller.
func TestCoordinatorPublishOptimisticOnceAnEstimateExists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.ReplicationFactor = 2

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// each rank needs more than one observation before the estimator will report anything,
		// so several lookups are run to warm it
		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}
		for _, n := range nodes[1:] {
			_, _, err = c.QueryClosest(ctx, n.NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
			require.NoError(t, err)
		}

		_, err = c.NetworkSize()
		require.NoError(t, err)

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.PublishOptimistic(ctx, msg)
		require.NoError(t, err)

		require.Positive(t, stats.StoreRequests)
		require.Equal(t, stats.StoreRequests, stats.StoreSuccess+stats.StoreFailure)
		require.False(t, stats.Start.IsZero())
		require.False(t, stats.End.Before(stats.Start))
	})
}

// TestCoordinatorPublishFallsBackWithoutEstimate checks that a publish started before the
// coordinator can estimate the size of the network still stores the record, by using the follow
// up strategy rather than the optimistic one that would refuse without an estimate.
func TestCoordinatorPublishFallsBackWithoutEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.ReplicationFactor = 2

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		// nothing has been looked up, so the estimator has nothing to work from
		_, err = c.NetworkSize()
		require.ErrorIs(t, err, netsize.ErrNotEnoughData)

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.Publish(ctx, msg)
		require.NoError(t, err)

		// the follow up strategy runs a lookup to completion before storing, so both phases have
		// counts; the optimistic strategy would have refused without an estimate
		require.Positive(t, stats.QueryRequests)
		require.Positive(t, stats.StoreRequests)
		require.Equal(t, stats.StoreRequests, stats.StoreSuccess+stats.StoreFailure)
	})
}

// TestCoordinatorPublishUsesOptimisticWithEstimate checks that a publish stores the record once
// the coordinator has an estimate to work from, taking the optimistic path rather than falling
// back.
func TestCoordinatorPublishUsesOptimisticWithEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.ReplicationFactor = 2

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
			return nil
		}
		for _, n := range nodes[1:] {
			_, _, err = c.QueryClosest(ctx, n.NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
			require.NoError(t, err)
		}

		_, err = c.NetworkSize()
		require.NoError(t, err)

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.Publish(ctx, msg)
		require.NoError(t, err)

		require.Positive(t, stats.StoreRequests)
		require.Equal(t, stats.StoreRequests, stats.StoreSuccess+stats.StoreFailure)
	})
}

// TestCoordinatorPublishFollowUpReportsBothPhases checks that a follow up publish reports the
// lookup that found the nodes as well as the stores that followed it.
func TestCoordinatorPublishFollowUpReportsBothPhases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		ccfg.ReplicationFactor = 2

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.PublishFollowUp(ctx, msg)
		require.NoError(t, err)

		// the lookup runs to completion before any store, so both phases have counts
		require.Positive(t, stats.QueryRequests)
		require.Equal(t, stats.QueryRequests, stats.QuerySuccess+stats.QueryFailure)
		require.Positive(t, stats.StoreRequests)
		require.Equal(t, stats.StoreRequests, stats.StoreSuccess+stats.StoreFailure)
	})
}

// TestCoordinatorPublishStaticReportsNoLookup checks that a static publish, which runs no
// lookup, reports zero for the query counts rather than leaving them to be guessed at.
func TestCoordinatorPublishStaticReportsNoLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.PublishStatic(ctx, msg, []tiny.Node{nodes[1].NodeID, nodes[2].NodeID}, 2)
		require.NoError(t, err)

		require.Zero(t, stats.QueryRequests)
		require.Zero(t, stats.QuerySuccess)
		require.Zero(t, stats.QueryFailure)
		require.Equal(t, 2, stats.StoreRequests)
		require.Equal(t, 2, stats.StoreSuccess)
	})
}

// TestCoordinatorPublishStaticNilVerifyResponse checks that a publish whose VerifyResponse is nil
// counts every reply as stored.
func TestCoordinatorPublishStaticNilVerifyResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.Publish.VerifyResponse = nil

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		msg := tiny.Message{Content: "store this", TargetKey: nodes[3].NodeID.Key()}
		stats, err := c.PublishStatic(ctx, msg, []tiny.Node{nodes[1].NodeID, nodes[2].NodeID}, 2)
		require.NoError(t, err)
		require.Equal(t, 2, stats.StoreSuccess)
	})
}

// regionRecordContent tags the messages a region publish sends, so the recording router can pick
// them out from the survey's find-closer traffic.
const regionRecordContent = "region-record"

// regionTarget mints a survey target for a region by placing its prefix bits in the high bits of a
// tiny key.
func regionTarget(region bitstr.Key) (tiny.Key, error) {
	var v uint8
	for i := range len(region) {
		v <<= 1
		if region.Bit(i) == 1 {
			v |= 1
		}
	}
	v <<= (8 - len(region))
	return tiny.Key(v), nil
}

// recordingRouter wraps a router and records the store messages sent through it.
type recordingRouter struct {
	inner  coordt.Router[tiny.Key, tiny.Node, tiny.Message]
	mu     sync.Mutex
	stores []regionStore
}

type regionStore struct {
	key tiny.Key
	to  tiny.Node
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*recordingRouter)(nil)

func (r *recordingRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	if req.Content == regionRecordContent {
		r.mu.Lock()
		r.stores = append(r.stores, regionStore{key: req.TargetKey, to: to})
		r.mu.Unlock()
	}
	return r.inner.SendMessage(ctx, to, req, deadline)
}

func (r *recordingRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	return r.inner.GetClosestNodes(ctx, to, target, deadline)
}

func (r *recordingRouter) storedWith() map[tiny.Key][]tiny.Node {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[tiny.Key][]tiny.Node{}
	for _, s := range r.stores {
		out[s.key] = append(out[s.key], s.to)
	}
	return out
}

// TestCoordinatorRegionSurveyTriggersPublish drives the region publishing path end to end.
func TestCoordinatorRegionSurveyTriggersPublish(t *testing.T) {
	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// seed the local routing table with the other nodes so the survey has somewhere to walk from
	for _, n := range nodes[1:] {
		nodes[0].RoutingTable.AddNode(n.NodeID)
	}

	ks := keystore.New[tiny.Key]()
	keys := []tiny.Key{0b0000_0001, 0b0100_0000, 0b1000_0001}
	for _, k := range keys {
		ks.Add(k)
	}

	rtr := &recordingRouter{inner: nodes[0].Router}

	ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
	ccfg.ReplicationFactor = 2
	ccfg.Publish.EnableSurvey = true
	ccfg.Publish.SurveyTargetFunc = regionTarget
	ccfg.Publish.SurveyInitialPrefixLen = 0
	ccfg.Publish.Keystore = ks
	ccfg.Publish.RecordSource = func(k tiny.Key) tiny.Message {
		return tiny.Message{Content: regionRecordContent, TargetKey: k}
	}

	c, err := NewCoordinator(self, rtr, nodes[0].RoutingTable, ccfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.NoError(t, c.Start())

	// the survey of the single region finishes and its region publish stores every provided key
	require.Eventually(t, func() bool {
		stored := rtr.storedWith()
		for _, k := range keys {
			if len(stored[k]) == 0 {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond, "every provided key should be stored")

	// the surveyed region holds the other nodes, so every store lands on one of them
	members := map[string]bool{}
	for _, n := range nodes[1:] {
		members[n.NodeID.String()] = true
	}

	// every node a key was stored with belongs to the surveyed region and is used only once per key
	for k, tos := range rtr.storedWith() {
		require.LessOrEqual(t, len(tos), ccfg.ReplicationFactor, "a key is stored with at most the replication factor of nodes")
		seen := map[string]bool{}
		for _, to := range tos {
			require.True(t, members[to.String()], "a stored node must belong to the surveyed region")
			require.False(t, seen[to.String()], "a key must not be stored with the same node twice")
			seen[to.String()] = true
		}
		require.Contains(t, keys, k, "only provided keys are stored")
	}
}

// TestCoordinatorReplicationFactorDrivesLookups checks that every lookup the coordinator starts
// converges on ReplicationFactor nodes rather than a fixed number.
func TestCoordinatorReplicationFactorDrivesLookups(t *testing.T) {
	const k = 8

	// newCoordinator returns a coordinator for the first of 40 nodes, which knows every other
	// node, so each lookup has more than enough nodes to contact
	newCoordinator := func(t *testing.T, ctx context.Context, opts ...func(*CoordinatorConfig[tiny.Key, tiny.Node, tiny.Message])) (*Coordinator[tiny.Key, tiny.Node, tiny.Message], []*testPeer) {
		_, nodes, err := linearTopology(40)
		require.NoError(t, err)

		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.ReplicationFactor = k
		for _, n := range nodes[1:] {
			nodes[0].RoutingTable.AddNode(n.NodeID)
			nodes[0].Router.AddToPeerStore(ctx, n.NodeID)
			cfg.Routing.BootstrapPeers = append(cfg.Routing.BootstrapPeers, n.NodeID)
		}
		for _, opt := range opts {
			opt(cfg)
		}

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())
		return c, nodes
	}

	t.Run("closest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, ctx)

			closest, _, err := c.QueryClosest(ctx, nodes[39].NodeID.Key(), nil, nil)
			require.NoError(t, err)
			require.Len(t, closest, k)
		})
	})

	t.Run("bootstrap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			// one request at a time makes the bootstrap visit nodes strictly closest first, so
			// the number it contacts does not depend on the order in which replies arrive
			c, _ := newCoordinator(t, ctx, func(cfg *CoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]) {
				cfg.Routing.BootstrapRequestConcurrency = 1
			})

			rn := NewBufferedRoutingNotifier[tiny.Key, tiny.Node]()
			c.SetRoutingNotifier(rn)
			require.NoError(t, c.Bootstrap(ctx))
			synctest.Wait()

			ev, err := rn.Expect(ctx, &EventBootstrapFinished{})
			require.NoError(t, err)
			stats := ev.(*EventBootstrapFinished).Stats
			require.Equal(t, k, stats.Success)
		})
	})

	t.Run("follow up publish", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := kadtest.CtxBubble(t)
			c, nodes := newCoordinator(t, ctx)

			msg := tiny.Message{Content: "store this", TargetKey: nodes[39].NodeID.Key()}
			stats, err := c.PublishFollowUp(ctx, msg)
			require.NoError(t, err)
			require.Equal(t, k, stats.StoreRequests)
		})
	})
}
