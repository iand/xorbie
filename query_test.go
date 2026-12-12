package xorbie

import (
	"context"
	"fmt"
	"math/bits"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/kadtest"
	"github.com/iand/xorbie/internal/tiny"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/query"
)

func TestQueryConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()

		require.NoError(t, cfg.Validate())
	})

	t.Run("logger not nil", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
		cfg.Logger = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("tracer not nil", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
		cfg.Tracer = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("query concurrency positive", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()

		cfg.Concurrency = 0
		require.Error(t, cfg.Validate())
		cfg.Concurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("query timeout positive", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()

		cfg.Timeout = 0
		require.Error(t, cfg.Validate())
		cfg.Timeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("request concurrency positive", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()

		cfg.RequestConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.RequestConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("request timeout positive", func(t *testing.T) {
		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()

		cfg.RequestTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.RequestTimeout = -1
		require.Error(t, cfg.Validate())
	})
}

func TestQueryBehaviourBase(t *testing.T) {
	suite.Run(t, new(QueryBehaviourBaseTestSuite))
}

type QueryBehaviourBaseTestSuite struct {
	suite.Suite

	cfg   *QueryConfig[tiny.Key, tiny.Node]
	top   *testTopology
	nodes []*testPeer
}

func (ts *QueryBehaviourBaseTestSuite) SetupTest() {
	top, nodes, err := linearTopology(4)
	ts.Require().NoError(err)

	ts.top = top
	ts.nodes = nodes

	ts.cfg = DefaultQueryConfig[tiny.Key, tiny.Node]()
}

func (ts *QueryBehaviourBaseTestSuite) TestNotifiesNoProgress() {
	t := ts.T()
	ctx := kadtest.CtxShort(t)

	target := ts.nodes[3].NodeID.Key()
	rt := ts.nodes[0].RoutingTable
	seeds := rt.NearestNodes(target, 5)

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](ts.nodes[0].NodeID, ts.cfg)
	ts.Require().NoError(err)

	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)
	cmd := &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        "test",
		Target:            target,
		KnownClosestNodes: seeds,
		Notify:            waiter,
		NumResults:        10,
	}

	// queue the start of the query
	b.Notify(ctx, cmd)

	// behaviour should emit EventOutboundGetCloserNodes to start the query
	bev, ok := b.Perform(ctx)
	ts.Require().True(ok)
	ts.Require().IsType(&EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

	egc := bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
	ts.Require().True(egc.To.Equal(ts.nodes[1].NodeID))

	// notify failure
	b.Notify(ctx, &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
		ActivityID: "test",
		To:         egc.To,
		Target:     target,
	})

	// query will process the response and notify that node 1 is non connective
	bev, ok = b.Perform(ctx)
	ts.Require().True(ok)
	ts.Require().IsType(&EventNotifyNonConnectivity[tiny.Key, tiny.Node]{}, bev)

	// ensure that the waiter received query finished event
	kadtest.ReadItem(t, ctx, waiter.Finished())
}

func (ts *QueryBehaviourBaseTestSuite) TestNotifiesQueryProgressed() {
	t := ts.T()
	ctx := kadtest.CtxShort(t)

	target := ts.nodes[3].NodeID.Key()
	rt := ts.nodes[0].RoutingTable
	seeds := rt.NearestNodes(target, 5)

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](ts.nodes[0].NodeID, ts.cfg)
	ts.Require().NoError(err)

	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)
	cmd := &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        "test",
		Target:            target,
		KnownClosestNodes: seeds,
		Notify:            waiter,
		NumResults:        10,
	}

	// queue the start of the query
	b.Notify(ctx, cmd)

	// behaviour should emit EventOutboundGetCloserNodes to start the query
	bev, ok := b.Perform(ctx)
	ts.Require().True(ok)
	ts.Require().IsType(&EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

	egc := bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
	ts.Require().True(egc.To.Equal(ts.nodes[1].NodeID))

	// notify success
	b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  "test",
		To:          egc.To,
		Target:      target,
		CloserNodes: ts.nodes[1].RoutingTable.NearestNodes(target, 5),
	})

	// query will process the response and ask node 1 for closer nodes
	bev, ok = b.Perform(ctx)
	ts.Require().True(ok)
	ts.Require().IsType(&EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

	// ensure that the waiter received query progressed event
	kadtest.ReadItem(t, ctx, waiter.Progressed())
}

func (ts *QueryBehaviourBaseTestSuite) TestNotifiesQueryFinished() {
	t := ts.T()
	ctx := kadtest.CtxShort(t)

	target := ts.nodes[3].NodeID.Key()
	rt := ts.nodes[0].RoutingTable
	seeds := rt.NearestNodes(target, 5)

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](ts.nodes[0].NodeID, ts.cfg)
	ts.Require().NoError(err)

	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)
	cmd := &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        "test",
		Target:            target,
		KnownClosestNodes: seeds,
		Notify:            waiter,
		NumResults:        10,
	}

	// queue the start of the query
	b.Notify(ctx, cmd)

	// behaviour should emit EventOutboundGetCloserNodes to start the query
	bev, ok := b.Perform(ctx)
	ts.Require().True(ok)
	ts.Require().IsType(&EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

	egc := bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
	ts.Require().True(egc.To.Equal(ts.nodes[1].NodeID))

	// notify success
	b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  "test",
		To:          egc.To,
		Target:      target,
		CloserNodes: ts.nodes[1].RoutingTable.NearestNodes(target, 5),
	})

	// skip events until next EventOutboundGetCloserNodes is reached
	for {
		bev, ok = b.Perform(ctx)
		ts.Require().True(ok)

		egc, ok = bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
		if ok {
			break
		}
	}

	// ensure that the waiter received query progressed event
	wev := kadtest.ReadItem(t, ctx, waiter.Progressed())
	ts.Require().True(wev.Event.NodeID.Equal(ts.nodes[1].NodeID))

	// notify success for last seen EventOutboundGetCloserNodes but supply no further nodes
	b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID: "test",
		To:         egc.To,
		Target:     target,
	})

	// skip events until behaviour runs out of work
	for {
		_, ok = b.Perform(ctx)
		if !ok {
			break
		}
	}

	// ensure that the waiter received query progressed event
	kadtest.ReadItem(t, ctx, waiter.Progressed())

	// ensure that the waiter received query  event
	kadtest.ReadItem(t, ctx, waiter.Finished())
}

// TestQueryBehaviourQueuesOneAddNodesPerResponse checks that a successful response queues a
// single [EventAddNodes] holding all of its closer nodes, and none when it has none.
func TestQueryBehaviourQueuesOneAddNodesPerResponse(t *testing.T) {
	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	testCases := []struct {
		name   string
		closer []tiny.Node
		want   [][]tiny.Node
	}{
		{
			name:   "no closer nodes",
			closer: []tiny.Node{},
			want:   nil,
		},
		{
			name:   "two closer nodes",
			closer: []tiny.Node{nodes[2].NodeID, nodes[3].NodeID},
			want:   [][]tiny.Node{{nodes[2].NodeID, nodes[3].NodeID}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			target := nodes[3].NodeID.Key()
			b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, DefaultQueryConfig[tiny.Key, tiny.Node]())
			require.NoError(t, err)

			b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
				ActivityID:        "test",
				Target:            target,
				KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
				Notify:            NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5),
				NumResults:        10,
			})
			bev, ok := b.Perform(ctx)
			require.True(t, ok)
			require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

			b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
				ActivityID:  "test",
				To:          nodes[1].NodeID,
				Target:      target,
				CloserNodes: tc.closer,
			})

			var got [][]tiny.Node
			for _, ev := range PerformWhileReady(t, ctx, b) {
				if add, ok := ev.(*EventAddNodes[tiny.Key, tiny.Node]); ok {
					got = append(got, add.NodeIDs)
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// TestQueryBehaviourReportsConnectivityOnlyForSentRequests checks that a failed request is
// reported to routing as a node without connectivity, and that a request the network dropped
// before sending it is not.
func TestQueryBehaviourReportsConnectivityOnlyForSentRequests(t *testing.T) {
	_, nodes, err := linearTopology(2)
	require.NoError(t, err)

	testCases := []struct {
		name string
		err  error
		want []tiny.Node
	}{
		{
			name: "request failed",
			err:  context.DeadlineExceeded,
			want: []tiny.Node{nodes[1].NodeID},
		},
		{
			name: "request dropped",
			err:  ErrRequestDropped,
			want: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			target := nodes[1].NodeID.Key()
			b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, DefaultQueryConfig[tiny.Key, tiny.Node]())
			require.NoError(t, err)

			b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
				ActivityID:        "test",
				Target:            target,
				KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
				Notify:            NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5),
				NumResults:        10,
			})
			bev, ok := b.Perform(ctx)
			require.True(t, ok)
			require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

			b.Notify(ctx, &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
				ActivityID: "test",
				To:         nodes[1].NodeID,
				Target:     target,
				Err:        tc.err,
			})

			var got []tiny.Node
			for _, ev := range PerformWhileReady(t, ctx, b) {
				if nc, ok := ev.(*EventNotifyNonConnectivity[tiny.Key, tiny.Node]); ok {
					got = append(got, nc.NodeID)
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// TestQueryBehaviourRequestConcurrency asserts that a query with more seeds
// than its request concurrency dispatches up to that concurrency, rather than
// one request at a time.
//
// The behaviour is driven exactly as [Coordinator.eventLoop] drives it, which
// is the point: the pool is willing to dispatch three requests, but it only
// gets the chance if the behaviour keeps signalling that it is ready.
func TestQueryBehaviourRequestConcurrency(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(6)
	require.NoError(t, err)

	cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
	cfg.Concurrency = 3
	cfg.RequestConcurrency = 3

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
	require.NoError(t, err)

	seeds := []tiny.Node{
		nodes[1].NodeID,
		nodes[2].NodeID,
		nodes[3].NodeID,
		nodes[4].NodeID,
		nodes[5].NodeID,
	}

	b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        "test",
		Target:            nodes[5].NodeID.Key(),
		KnownClosestNodes: seeds,
		NumResults:        10,
	})

	evs := PerformWhileReady(t, ctx, b)

	var requested []tiny.Node
	for _, ev := range evs {
		if oev, ok := ev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node]); ok {
			requested = append(requested, oev.To)
		}
	}

	require.Len(t, requested, cfg.RequestConcurrency, "expected one outbound request per unit of request concurrency, got requests to %v", requested)
}

// TestQueryBehaviourQueryRequestConcurrency checks that a query started with its own request
// concurrency dispatches that many requests in place of the behaviour's configured value.
func TestQueryBehaviourQueryRequestConcurrency(t *testing.T) {
	testCases := []struct {
		name    string
		message bool
	}{
		{name: "find closer"},
		{name: "message", message: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			_, nodes, err := linearTopology(8)
			require.NoError(t, err)

			cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
			cfg.RequestConcurrency = 3

			b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
			require.NoError(t, err)

			var seeds []tiny.Node
			for _, n := range nodes[1:] {
				seeds = append(seeds, n.NodeID)
			}
			target := nodes[7].NodeID.Key()

			if tc.message {
				b.Notify(ctx, &EventStartMessageQuery[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID:         "test",
					Target:             target,
					Message:            tiny.Message{Content: "msg", TargetKey: target},
					KnownClosestNodes:  seeds,
					NumResults:         10,
					RequestConcurrency: 5,
				})
			} else {
				b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID:         "test",
					Target:             target,
					KnownClosestNodes:  seeds,
					NumResults:         10,
					RequestConcurrency: 5,
				})
			}

			requested := 0
			for _, ev := range PerformWhileReady(t, ctx, b) {
				switch ev.(type) {
				case *EventOutboundGetCloserNodes[tiny.Key, tiny.Node], *EventOutboundSendMessage[tiny.Key, tiny.Node, tiny.Message]:
					requested++
				}
			}
			require.Equal(t, 5, requested)
		})
	}
}

// TestQueryBehaviourNotifiesQueryTimeout checks that a query which runs out of time tells
// its waiter so and releases the notifier that was held for it.
func TestQueryBehaviourNotifiesQueryTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// the query outlives the deadline kadtest.CtxBubble would give, since the sleep
		// that expires it moves the same fake clock
		ctx := t.Context()

		_, nodes, err := linearTopology(3)
		require.NoError(t, err)

		cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
		cfg.Timeout = time.Minute

		// one request at a time, so the query has nothing to do but wait for the response
		// that never arrives
		cfg.RequestConcurrency = 1

		// the request must outlive the query, otherwise the query ends by running out of
		// nodes to contact rather than by running out of time
		cfg.RequestTimeout = time.Hour

		b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
		require.NoError(t, err)

		waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)
		b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
			ActivityID:        "test",
			Target:            nodes[2].NodeID.Key(),
			KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
			Notify:            waiter,
			NumResults:        10,
		})

		bev, ok := b.Perform(ctx)
		require.True(t, ok)
		require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)
		require.Len(t, b.notifiers, 1)

		// the node never responds and the query runs out of time
		time.Sleep(2 * cfg.Timeout)
		synctest.Wait()
		_, ok = b.Perform(ctx)
		require.False(t, ok)

		wev := kadtest.ReadItem(t, ctx, waiter.Finished())
		require.ErrorIs(t, wev.Event.Err, coordt.ErrQueryTimeout)
		require.Equal(t, coordt.ActivityID("test"), wev.Event.ActivityID)

		// the notifier is not retained for a query the pool has removed
		require.Empty(t, b.notifiers)
	})
}

// TestQueryTimeoutUnblocksWaitForQuery checks that a caller waiting on a query that runs
// out of time is given a timeout error rather than being left blocked until its own
// context expires.
func TestQueryTimeoutUnblocksWaitForQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// the query outlives the deadline kadtest.CtxBubble would give, since the sleep
		// that expires it moves the same fake clock
		ctx := t.Context()
		activityID := coordt.ActivityID("test")

		_, nodes, err := linearTopology(3)
		require.NoError(t, err)

		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.Query.Timeout = time.Minute
		cfg.Query.RequestConcurrency = 1

		// the request must outlive the query, otherwise the query ends by running out of
		// nodes to contact rather than by running out of time
		cfg.Query.RequestTimeout = time.Hour

		// the coordinator is not started so the test drives the query behaviour itself
		// rather than racing the event loop
		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)

		waiterDone := make(chan struct{})
		var waitErr error
		go func() {
			defer close(waiterDone)
			_, _, waitErr = c.waitForQuery(ctx, activityID, waiter, func(ctx context.Context, id tiny.Node, resp tiny.Message, stats coordt.QueryStats) error {
				return nil
			})
		}()

		c.queryBehaviour.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
			ActivityID:        activityID,
			Target:            nodes[2].NodeID.Key(),
			KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
			Notify:            waiter,
			NumResults:        10,
		})

		bev, ok := c.queryBehaviour.Perform(ctx)
		require.True(t, ok)
		require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, bev)

		// the node never responds and the query runs out of time
		time.Sleep(2 * cfg.Query.Timeout)
		synctest.Wait()
		_, ok = c.queryBehaviour.Perform(ctx)
		require.False(t, ok)

		kadtest.AssertClosed(t, ctx, waiterDone)
		require.ErrorIs(t, waitErr, coordt.ErrQueryTimeout)
	})
}

// TestQueryDeadlockRegression checks that a waiter which is slow to consume query events
// does not deadlock against the behaviour producing them.
func TestQueryDeadlockRegression(t *testing.T) {
	ctx := kadtest.CtxShort(t)
	msg := tiny.Message{}
	activityID := coordt.ActivityID("test")

	_, nodes, err := linearTopology(3)
	require.NoError(t, err)

	// it would be better to just work with the queryBehaviour in this test.
	// However, we want to test as many parts as possible and waitForQuery
	// is defined on the coordinator. Therefore, we instantiate a coordinator
	// and do not start it, to control state machine progression.
	c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	// define a function that produces success messages
	successMsg := func(to tiny.Node, closer ...tiny.Node) *EventSendMessageSuccess[tiny.Key, tiny.Node, tiny.Message] {
		return &EventSendMessageSuccess[tiny.Key, tiny.Node, tiny.Message]{
			ActivityID:  activityID,
			Request:     msg,
			To:          to,
			Response:    tiny.Message{},
			CloserNodes: closer,
		}
	}

	// start query
	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](5)
	wrappedWaiter := NewQueryMonitorHook(waiter)

	var waitErr error
	waiterDone := make(chan struct{})
	waiterMsg := make(chan struct{})
	go func() {
		defer close(waiterDone)
		defer close(waiterMsg)
		_, _, waitErr = c.waitForQuery(ctx, activityID, waiter, func(ctx context.Context, id tiny.Node, resp tiny.Message, stats coordt.QueryStats) error {
			waiterMsg <- struct{}{}
			return coordt.ErrSkipRemaining
		})
	}()

	// start the message query
	c.queryBehaviour.Notify(ctx, &EventStartMessageQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        activityID,
		Target:            msg.Target(),
		Message:           msg,
		KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
		Notify:            wrappedWaiter,
		NumResults:        0,
	})

	// advance state machines and assert that the state machine
	// wants to send an outbound message to another peer
	ev, _ := c.queryBehaviour.Perform(ctx)
	require.IsType(t, &EventOutboundSendMessage[tiny.Key, tiny.Node, tiny.Message]{}, ev)

	// simulate a successful response from another node that returns one new node
	// This should result in a message for the waiter
	c.queryBehaviour.Notify(ctx, successMsg(nodes[1].NodeID, nodes[2].NodeID))

	// Because we're blocking on the waiterMsg channel in the waitForQuery
	// method above, we simulate a slow receiving waiter.

	// Advance the query pool state machine. Because we returned a new node above,
	// the query pool state machine wants to send another outbound query, and the
	// behaviour has queued an event to notify the routing table of the new node.
	// The order the two are returned in does not matter here.
	var addNode, sendMessage int
	for range 2 {
		ev, ok := c.queryBehaviour.Perform(ctx)
		require.True(t, ok)
		switch ev.(type) {
		case *EventAddNodes[tiny.Key, tiny.Node]:
			addNode++
		case *EventOutboundSendMessage[tiny.Key, tiny.Node, tiny.Message]:
			sendMessage++
		default:
			t.Fatalf("unexpected event %T", ev)
		}
	}
	require.Equal(t, 1, addNode)
	require.Equal(t, 1, sendMessage)

	notifiedWhileBusy := make(chan struct{})
	var once sync.Once
	wrappedWaiter.BeforeProgressed = func() {
		once.Do(func() {
			close(notifiedWhileBusy)
		})
	}

	// Simulate a successful response from the new node. This node didn't return
	// any new nodes to contact, so the behaviour notifies the waiter that the
	// query progressed and then that it finished, while the waiter is still
	// blocked in the callback for the previous progress event.
	c.queryBehaviour.Notify(ctx, successMsg(nodes[2].NodeID))

	for {
		if _, ok := c.queryBehaviour.Perform(ctx); !ok {
			break
		}
	}

	// the behaviour notified the waiter without waiting for it to be ready
	kadtest.AssertClosed(t, ctx, notifiedWhileBusy)

	// release the slow waiter, whose callback returns coordt.ErrSkipRemaining and
	// so notifies the behaviour to stop the query
	kadtest.ReadItem(t, ctx, waiterMsg)

	// the waiter returns rather than deadlocking against the behaviour, which
	// would happen if either direction waited for the other
	kadtest.AssertClosed(t, ctx, waiterDone)
	require.NoError(t, waitErr)
}

// TestQueryBehaviourReportsDroppedQueryStart checks that a request to start a query that
// finds no room in the behaviour's inbound queue is reported to its caller as a finished
// query carrying ErrEventDropped. The caller waits on the monitor for a terminal event, so
// dropping the request silently would leave it waiting until its context expired.
func TestQueryBehaviourReportsDroppedQueryStart(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(2)
	require.NoError(t, err)

	cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
	cfg.QueueCapacity = 1

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
	require.NoError(t, err)

	// take the queue's only place
	b.Notify(ctx, &EventStopQuery{ActivityID: "filler"})

	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](1)
	b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: "dropped",
		Target:     nodes[1].NodeID.Key(),
		Notify:     waiter,
	})

	select {
	case wev := <-waiter.Finished():
		require.ErrorIs(t, wev.Event.Err, ErrEventDropped)
		require.Equal(t, coordt.ActivityID("dropped"), wev.Event.ActivityID)
	default:
		t.Fatal("caller was not told the query had been dropped")
	}

	require.Equal(t, int64(1), b.inbound.depth.Load())
}

// TestQueryBehaviourBoundsItsInboundQueue checks that the inbound queue never grows past its
// configured capacity however many events arrive.
func TestQueryBehaviourBoundsItsInboundQueue(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(2)
	require.NoError(t, err)

	cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
	cfg.QueueCapacity = 4

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
	require.NoError(t, err)

	for i := range 20 {
		b.Notify(ctx, &EventStopQuery{ActivityID: coordt.ActivityID(fmt.Sprintf("q%d", i))})
	}

	require.Equal(t, int64(cfg.QueueCapacity), b.inbound.depth.Load())
}

// runFindCloserQuery drives a find closer nodes query for target to completion, answering each
// request the behaviour makes with the nodes the contacted peer holds nearest to the target.
func runFindCloserQuery(t *testing.T, ctx context.Context, b *QueryBehaviour[tiny.Key, tiny.Node, tiny.Message], nodes []*testPeer, activityID coordt.ActivityID, target tiny.Key) {
	t.Helper()

	b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        activityID,
		Target:            target,
		KnownClosestNodes: nodes[0].RoutingTable.NearestNodes(target, 5),
		NumResults:        10,
	})

	routingTables := make(map[string]*testPeer, len(nodes))
	for _, n := range nodes {
		routingTables[n.NodeID.String()] = n
	}

	for range maxPerformIterations {
		bev, ok := b.Perform(ctx)
		if !ok {
			return
		}

		egc, ok := bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
		if !ok {
			continue
		}

		var closer []tiny.Node
		if peer, found := routingTables[egc.To.String()]; found {
			closer = peer.RoutingTable.NearestNodes(target, 5)
		}

		b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
			ActivityID:  activityID,
			To:          egc.To,
			Target:      target,
			CloserNodes: closer,
		})
	}

	t.Fatal("query did not finish")
}

// TestQueryBehaviourTracksQueryResults checks that the results of a completed query reach the
// configured network size estimator.
func TestQueryBehaviourTracksQueryResults(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(12)
	if err != nil {
		t.Fatalf("linear topology: %v", err)
	}

	nse, err := netsize.New[tiny.Key, tiny.Node](nil)
	if err != nil {
		t.Fatalf("new estimator: %v", err)
	}

	cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
	cfg.NetworkSize = nse

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
	if err != nil {
		t.Fatalf("new query behaviour: %v", err)
	}

	// Several queries are run so that each rank the estimator files a node under holds
	// observations of more than one distance, which is what lets it measure their spread.
	for i, target := range nodes[1:] {
		runFindCloserQuery(t, ctx, b, nodes, coordt.ActivityID(fmt.Sprintf("query-%d", i)), target.NodeID.Key())
	}

	est, err := nse.Estimate(time.Now())
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}

	if est.Samples == 0 {
		t.Error("got no samples, want the completed queries to have been tracked")
	}
}

// TestQueryNotifierOrder checks that progress events reach the reader in the order they were
// sent, whether they pass straight to the channel or wait in the notifier's backlog.
func TestQueryNotifierOrder(t *testing.T) {
	type op struct {
		send  string // send a progress event with this id
		read  int    // read this many events from the channel
		drain bool   // drain the backlog
	}

	testCases := []struct {
		name     string
		capacity int
		ops      []op
		want     []string // ids read, in order
		backlog  int      // events left in the backlog at the end
	}{
		{
			name:     "room in channel",
			capacity: 2,
			ops:      []op{{send: "1"}, {send: "2"}, {read: 2}},
			want:     []string{"1", "2"},
		},
		{
			name:     "full channel holds event",
			capacity: 1,
			ops:      []op{{send: "1"}, {send: "2"}, {read: 1}},
			want:     []string{"1"},
			backlog:  1,
		},
		{
			name:     "new event queued behind backlog",
			capacity: 1,
			ops:      []op{{send: "1"}, {send: "2"}, {send: "3"}, {read: 1}, {send: "4"}, {read: 1}, {drain: true}, {read: 1}, {drain: true}, {read: 1}},
			want:     []string{"1", "2", "3", "4"},
		},
		{
			name:     "drain fills free room in order",
			capacity: 2,
			ops:      []op{{send: "1"}, {send: "2"}, {send: "3"}, {send: "4"}, {send: "5"}, {read: 2}, {drain: true}, {read: 2}},
			want:     []string{"1", "2", "3", "4"},
			backlog:  1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](tc.capacity)
			n := &queryNotifier[tiny.Key, tiny.Node, tiny.Message, *EventQueryFinished[tiny.Key, tiny.Node]]{monitor: waiter}
			ctx := context.Background()

			var got []string
			for _, o := range tc.ops {
				switch {
				case o.send != "":
					n.TryNotifyProgressed(ctx, &EventQueryProgressed[tiny.Key, tiny.Node, tiny.Message]{ActivityID: coordt.ActivityID(o.send)})
				case o.read > 0:
					for range o.read {
						got = append(got, string((<-waiter.Progressed()).Event.ActivityID))
					}
				case o.drain:
					n.DrainPending()
				}
			}

			require.Equal(t, tc.want, got)
			require.Len(t, n.pending, tc.backlog)
		})
	}
}

// TestQueryNotifierFinish checks that finishing delivers the backlog that fits, closes the
// progress channel, sends the terminal event and discards later progress events.
func TestQueryNotifierFinish(t *testing.T) {
	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](2)
	n := &queryNotifier[tiny.Key, tiny.Node, tiny.Message, *EventQueryFinished[tiny.Key, tiny.Node]]{monitor: waiter}
	ctx := context.Background()

	for _, id := range []string{"1", "2", "3"} {
		n.TryNotifyProgressed(ctx, &EventQueryProgressed[tiny.Key, tiny.Node, tiny.Message]{ActivityID: coordt.ActivityID(id)})
	}

	// make room for one held event before finishing
	require.Equal(t, coordt.ActivityID("1"), (<-waiter.Progressed()).Event.ActivityID)

	n.NotifyFinished(ctx, &EventQueryFinished[tiny.Key, tiny.Node]{ActivityID: "done"})

	var got []string
	for ce := range waiter.Progressed() {
		got = append(got, string(ce.Event.ActivityID))
	}
	require.Equal(t, []string{"2", "3"}, got)
	require.Equal(t, coordt.ActivityID("done"), (<-waiter.Finished()).Event.ActivityID)

	require.False(t, n.TryNotifyProgressed(ctx, &EventQueryProgressed[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "late"}))
	require.Empty(t, n.pending)
}

// TestQueryBacklogReleasedWhenCallerGoes checks that the progress events held for a caller that
// has stopped reading are released once the caller's context ends, rather than kept for the
// life of the query.
func TestQueryBacklogReleasedWhenCallerGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(6)
		require.NoError(t, err)

		// the target node is known to the first node but never answers, so the query is still
		// running when the caller's context is cancelled
		nodes[0].RoutingTable.AddNode(nodes[5].NodeID)
		rtr := &stallRouter{Router: nodes[0].Router, stall: nodes[5].NodeID}

		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qb := c.queryBehaviour.(*QueryBehaviour[tiny.Key, tiny.Node, tiny.Message])
		held := func() int {
			qb.performMu.Lock()
			defer qb.performMu.Unlock()
			n := 0
			for _, w := range qb.notifiers {
				n += len(w.pending)
			}
			return n + len(qb.notifiers)
		}

		// the caller reads the first event and then stops reading until its context ends,
		// with a channel of two, so the responses that follow are held in the backlog
		queryCtx, cancel := context.WithCancel(ctx)
		reading := make(chan struct{})
		markReading := sync.OnceFunc(func() { close(reading) })
		done := make(chan error, 1)
		go func() {
			_, _, err := c.QueryClosest(queryCtx, nodes[5].NodeID.Key(), func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
				markReading()
				<-queryCtx.Done()
				return nil
			}, &QueryOptions{NumResults: 2})
			done <- err
		}()

		<-reading
		synctest.Wait()
		require.Positive(t, held())

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		synctest.Wait()
		require.Zero(t, held())
	})
}

// TestQuerySlowCallerPausesQuery checks that a query whose caller is slow to read its progress
// events stops sending requests once the events held for the caller reach the limit, and
// resumes once the caller catches up.
func TestQuerySlowCallerPausesQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		// each node knows only its neighbours in the chain, so a lookup from the first node
		// walks the chain one response at a time
		_, nodes, err := linearTopology(30)
		require.NoError(t, err)

		// the target node is known to the first node but does not answer before its request
		// times out, so the lookup cannot finish until the walk is done
		nodes[0].RoutingTable.AddNode(nodes[29].NodeID)
		rtr := &countingRouter{Router: &stallRouter{Router: nodes[0].Router, stall: nodes[29].NodeID}}
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.Query.RequestTimeout = 3 * time.Second
		c, err := NewCoordinator(nodes[0].NodeID, rtr, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		qb := c.queryBehaviour.(*QueryBehaviour[tiny.Key, tiny.Node, tiny.Message])
		backlog := func() (int, bool) {
			qb.performMu.Lock()
			defer qb.performMu.Unlock()
			for _, w := range qb.notifiers {
				return len(w.pending), w.paused
			}
			return 0, false
		}

		// the caller blocks in its first callback, with a progress channel of two
		const numResults = 2
		release := make(chan struct{})
		var seen int
		var stats coordt.QueryStats
		done := make(chan error, 1)
		go func() {
			var err error
			_, stats, err = c.QueryClosest(ctx, nodes[29].NodeID.Key(), func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
				seen++
				<-release
				return nil
			}, &QueryOptions{NumResults: numResults})
			done <- err
		}()

		synctest.Wait()
		pending, paused := backlog()
		require.True(t, paused)
		require.LessOrEqual(t, pending, numResults+cfg.Query.RequestConcurrency)

		// the paused query does not send requests while the caller is blocked
		blocked := rtr.count()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, blocked, rtr.count())

		// once the caller reads again the query resumes and runs to the end
		close(release)
		require.NoError(t, <-done)
		require.Greater(t, rtr.count(), blocked)
		require.Equal(t, stats.Success, seen)
	})
}

func TestQueryNotifierDrainPendingNoResend(t *testing.T) {
	// A progressed channel with room for a single event.
	waiter := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](1)
	n := &queryNotifier[tiny.Key, tiny.Node, tiny.Message, *EventQueryFinished[tiny.Key, tiny.Node]]{monitor: waiter}

	ctx := context.Background()
	first := &EventQueryProgressed[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "first"}
	second := &EventQueryProgressed[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "second"}

	// The first event fits in the channel buffer and is sent directly.
	require.True(t, n.TryNotifyProgressed(ctx, first))
	// The second event finds the buffer full and is held as pending.
	require.False(t, n.TryNotifyProgressed(ctx, second))

	// Consume the buffered event, freeing a slot.
	require.Equal(t, first, (<-waiter.Progressed()).Event)

	// Drain the pending event into the now-free slot.
	n.DrainPending()
	require.Equal(t, second, (<-waiter.Progressed()).Event)

	// A second drain must not resend the already-delivered event.
	n.DrainPending()
	select {
	case ce := <-waiter.Progressed():
		t.Fatalf("progressed event was redelivered: %v", ce.Event.ActivityID)
	default:
	}
}

// TestQueryClosestHonoursNumResults checks that a lookup stops at the number of results its
// caller asked for rather than at the default.
func TestQueryClosestHonoursNumResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(30)
		require.NoError(t, err)

		// the first node knows every other node, so the lookup has more than enough to contact
		for _, n := range nodes[1:] {
			nodes[0].RoutingTable.AddNode(n.NodeID)
			nodes[0].Router.AddToPeerStore(ctx, n.NodeID)
		}

		// one request at a time makes the lookup visit nodes strictly closest first, so the
		// number it contacts does not depend on the order in which replies arrive
		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.Query.RequestConcurrency = 1

		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		require.NoError(t, c.Start())

		const numResults = 5
		closest, stats, err := c.QueryClosest(ctx, nodes[29].NodeID.Key(), nil, &QueryOptions{NumResults: numResults})
		require.NoError(t, err)
		require.Len(t, closest, numResults)
		require.Equal(t, numResults, stats.Success)
	})
}

// TestQueryBehaviourCancelledIsNotTracked checks that a query stopped after one response does not
// add its partial result to the network size estimate, while a query that converges does.
func TestQueryBehaviourCancelledIsNotTracked(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(30)
	require.NoError(t, err)

	for _, n := range nodes[1:] {
		nodes[0].RoutingTable.AddNode(n.NodeID)
	}

	nse, err := netsize.New[tiny.Key, tiny.Node](nil)
	require.NoError(t, err)

	cfg := DefaultQueryConfig[tiny.Key, tiny.Node]()
	cfg.NetworkSize = nse

	b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, cfg)
	require.NoError(t, err)

	// LinearTopology gives node i the key bits.Reverse8(i), so a target built from a count of
	// at least len(nodes) is not the key of any node. A target that is a node's key puts the
	// closest node at distance zero in every lookup, and the estimator excludes a rank whose
	// observations have zero variance.
	freeKey := func(i int) tiny.Key { return tiny.Key(bits.Reverse8(uint8(len(nodes) + i))) }

	for i := range 5 {
		runFindCloserQuery(t, ctx, b, nodes, coordt.ActivityID(fmt.Sprintf("converged-%d", i)), freeKey(i))
	}

	before, err := nse.Estimate(time.Now())
	require.NoError(t, err)

	// start a query, answer its first request, then stop it before any other response arrives
	const stoppedID = coordt.ActivityID("stopped")
	target := freeKey(10)
	b.Notify(ctx, &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:        stoppedID,
		Target:            target,
		KnownClosestNodes: nodes[0].RoutingTable.NearestNodes(target, 5),
		NumResults:        10,
	})

	var first *EventOutboundGetCloserNodes[tiny.Key, tiny.Node]
	for first == nil {
		bev, ok := b.Perform(ctx)
		require.True(t, ok, "query made no request")
		first, _ = bev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
	}

	b.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID: stoppedID,
		To:         first.To,
		Target:     target,
	})
	b.Notify(ctx, &EventStopQuery{ActivityID: stoppedID})
	PerformWhileReady(t, ctx, b)

	after, err := nse.Estimate(time.Now())
	require.NoError(t, err)
	require.Equal(t, before.Samples, after.Samples, "a cancelled query should not be tracked")

	runFindCloserQuery(t, ctx, b, nodes, "converged-last", freeKey(11))

	converged, err := nse.Estimate(time.Now())
	require.NoError(t, err)
	require.Greater(t, converged.Samples, after.Samples, "a converged query should be tracked")
}

// TestQueryBehaviourFailedStartFinishesWaiter checks that a query that cannot start because its
// id is in use ends its waiter with an error at once, and leaves the running query's waiter alone.
func TestQueryBehaviourFailedStartFinishesWaiter(t *testing.T) {
	testCases := []struct {
		name        string
		firstWaiter bool // whether the running query has a waiter of its own
	}{
		{name: "running query has waiter", firstWaiter: true},
		{name: "running query has no waiter", firstWaiter: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			_, nodes, err := linearTopology(3)
			require.NoError(t, err)

			b, err := NewQueryBehaviour[tiny.Key, tiny.Node, tiny.Message](nodes[0].NodeID, nil)
			require.NoError(t, err)

			start := func(w *QueryWaiter[tiny.Key, tiny.Node, tiny.Message]) {
				ev := &EventStartFindCloserQuery[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID:        "same",
					Target:            nodes[2].NodeID.Key(),
					KnownClosestNodes: []tiny.Node{nodes[1].NodeID},
				}
				if w != nil {
					ev.Notify = w
				}
				b.Notify(ctx, ev)
				PerformWhileReady(t, ctx, b)
			}

			var first *QueryWaiter[tiny.Key, tiny.Node, tiny.Message]
			if tc.firstWaiter {
				first = NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](1)
			}
			start(first)

			second := NewQueryWaiter[tiny.Key, tiny.Node, tiny.Message](1)
			start(second)

			wev := kadtest.ReadItem(t, ctx, second.Finished())
			require.ErrorIs(t, wev.Event.Err, query.ErrDuplicateQuery)

			if tc.firstWaiter {
				select {
				case <-first.Finished():
					t.Fatal("running query's waiter was finished")
				default:
				}
			}
		})
	}
}
