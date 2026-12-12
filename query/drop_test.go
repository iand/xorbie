package query

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

// dropStep is one event given to a query in TestQueryRequestDropped.
type dropStep struct {
	kind  string        // poll, drop, dropFree, freed, freedAny, response or failure
	node  tiny.Node     // the node the event is about, unused for poll and freedAny
	after time.Duration // the time after epoch at which the event is given
}

// TestQueryRequestDropped checks how a query handles a request the network dropped for lack of
// capacity, and the capacity being freed afterwards.
func TestQueryRequestDropped(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	poll := func(after time.Duration) dropStep { return dropStep{kind: "poll", after: after} }

	testCases := []struct {
		name        string
		concurrency int
		numResults  int
		steps       []dropStep

		wantState            string // the type of the state returned by the last step
		wantNode             tiny.Node
		wantRequests         int
		wantSuccess          int
		wantFailure          int
		wantInFlight         int
		wantAwaitingCapacity int
	}{
		{
			name:        "capacity free when dropped asks the node again",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "dropFree", node: a},
			},
			wantState:    "findCloser",
			wantNode:     a,
			wantRequests: 1,
			wantInFlight: 1,
		},
		{
			name:        "capacity not free keeps the slot and waits",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				poll(0),
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "waiting node at the request limit stops other nodes being asked",
			concurrency: 2,
			steps: []dropStep{
				poll(0),
				poll(0),
				{kind: "drop", node: a},
				poll(0),
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         2,
			wantInFlight:         2,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "capacity freed for the node asks it again",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "freed", node: a},
			},
			wantState:    "findCloser",
			wantNode:     a,
			wantRequests: 1,
			wantInFlight: 1,
		},
		{
			name:        "capacity freed for another node leaves the node waiting",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "freed", node: b},
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "capacity freed for all nodes asks every waiting node again",
			concurrency: 2,
			steps: []dropStep{
				poll(0),
				poll(0),
				{kind: "drop", node: a},
				{kind: "drop", node: b},
				{kind: "freedAny"},
				poll(0),
			},
			wantState:    "findCloser",
			wantNode:     b,
			wantRequests: 2,
			wantInFlight: 2,
		},
		{
			name:        "request deadline passing while waiting marks the node unresponsive",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				poll(2 * time.Minute),
			},
			wantState:    "findCloser",
			wantNode:     b,
			wantRequests: 2,
			wantFailure:  1,
			wantInFlight: 1,
		},
		{
			name:        "waiting node nearer than the results stops the query finishing",
			concurrency: 2,
			numResults:  1,
			steps: []dropStep{
				poll(0),
				poll(0),
				{kind: "drop", node: a},
				{kind: "response", node: b},
			},
			wantState:            "findCloser",
			wantNode:             c,
			wantRequests:         3,
			wantSuccess:          1,
			wantInFlight:         2,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "response for a waiting node is ignored",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "response", node: a},
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "failure for a waiting node is ignored",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "failure", node: a},
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "drop for a node not waiting is ignored",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: c},
			},
			wantState:    "waitingAtCapacity",
			wantRequests: 1,
			wantInFlight: 1,
		},
		{
			name:        "second drop for a waiting node is ignored",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "drop", node: a},
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
		{
			name:        "dropped again after being asked again waits again",
			concurrency: 1,
			steps: []dropStep{
				poll(0),
				{kind: "drop", node: a},
				{kind: "freed", node: a},
				{kind: "drop", node: a},
			},
			wantState:            "waitingAtCapacity",
			wantRequests:         1,
			wantInFlight:         1,
			wantAwaitingCapacity: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			cfg := DefaultQueryConfig()
			cfg.Concurrency = tc.concurrency
			if tc.numResults > 0 {
				cfg.NumResults = tc.numResults
			}

			iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)
			qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), coordt.ActivityID("test"), target, iter, []tiny.Node{a, b, c}, cfg)
			require.NoError(t, err)

			var state QueryState
			for _, s := range tc.steps {
				now := epoch.Add(s.after)
				switch s.kind {
				case "poll":
					state = qry.Advance(ctx, now, &EventQueryPoll{})
				case "drop":
					state = qry.Advance(ctx, now, &EventQueryRequestDropped[tiny.Key, tiny.Node]{NodeID: s.node})
				case "dropFree":
					state = qry.Advance(ctx, now, &EventQueryRequestDropped[tiny.Key, tiny.Node]{NodeID: s.node, CapacityFree: true})
				case "freed":
					qry.capacityFreed(s.node, false)
					state = qry.Advance(ctx, now, &EventQueryPoll{})
				case "freedAny":
					qry.capacityFreed(tiny.Node{}, true)
					state = qry.Advance(ctx, now, &EventQueryPoll{})
				case "response":
					state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: s.node})
				case "failure":
					state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: s.node})
				default:
					t.Fatalf("unknown step %q", s.kind)
				}
				require.LessOrEqual(t, qry.stats.Success+qry.stats.Failure, qry.stats.Requests, "after %s", s.kind)
			}

			switch st := state.(type) {
			case *StateQueryFindCloser[tiny.Key, tiny.Node]:
				require.Equal(t, "findCloser", tc.wantState)
				require.Equal(t, tc.wantNode, st.NodeID)
			case *StateQueryWaitingAtCapacity:
				require.Equal(t, "waitingAtCapacity", tc.wantState)
			case *StateQueryWaitingWithCapacity:
				require.Equal(t, "waitingWithCapacity", tc.wantState)
			case *StateQueryFinished[tiny.Key, tiny.Node]:
				require.Equal(t, "finished", tc.wantState)
			default:
				t.Fatalf("unexpected state %T", state)
			}

			require.Equal(t, tc.wantRequests, qry.stats.Requests, "requests")
			require.Equal(t, tc.wantSuccess, qry.stats.Success, "success")
			require.Equal(t, tc.wantFailure, qry.stats.Failure, "failure")
			require.Equal(t, tc.wantInFlight, qry.inFlight, "in flight")
			require.Equal(t, tc.wantAwaitingCapacity, qry.awaitingCapacity, "awaiting capacity")
		})
	}
}

// TestPoolCapacityFreedReachesEveryQuery checks that capacity freed for a node lets every query
// waiting on that node ask it again, not only the first.
func TestPoolCapacityFreedReachesEveryQuery(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100)

	cfg := DefaultPoolConfig()
	cfg.QueryConcurrency = 1
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	for _, id := range []coordt.ActivityID{"q1", "q2"} {
		state := p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
			ActivityID: id,
			Target:     target,
			Seed:       []tiny.Node{a},
		})
		require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	}

	for _, id := range []coordt.ActivityID{"q1", "q2"} {
		state := p.Advance(ctx, epoch, &EventPoolRequestDropped[tiny.Key, tiny.Node]{ActivityID: id, NodeID: a})
		require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	}

	p.CapacityFreed(a, false)

	asked := map[coordt.ActivityID]bool{}
	for range 2 {
		state := p.Advance(ctx, epoch, &EventPoolPoll{})
		st, ok := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
		require.True(t, ok, "got %T", state)
		require.Equal(t, a, st.NodeID)
		asked[st.ActivityID] = true
	}
	require.Equal(t, map[coordt.ActivityID]bool{"q1": true, "q2": true}, asked)
}
