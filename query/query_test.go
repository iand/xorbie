package query

import (
	"context"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/key"
	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

func TestQueryConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultQueryConfig()
		require.NoError(t, cfg.Validate())
	})

	t.Run("request timeout positive", func(t *testing.T) {
		cfg := DefaultQueryConfig()
		cfg.RequestTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.RequestTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("concurrency positive", func(t *testing.T) {
		cfg := DefaultQueryConfig()
		cfg.Concurrency = 0
		require.Error(t, cfg.Validate())
		cfg.Concurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("num results positive", func(t *testing.T) {
		cfg := DefaultQueryConfig()
		cfg.NumResults = 0
		require.Error(t, cfg.Validate())
		cfg.NumResults = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("timeout positive", func(t *testing.T) {
		cfg := DefaultQueryConfig()
		cfg.Timeout = 0
		require.Error(t, cfg.Validate())
		cfg.Timeout = -1
		require.Error(t, cfg.Validate())
	})
}

func TestQueryMessagesNode(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	// one known node to start with
	knownNodes := []tiny.Node{a}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is request to send a message to the node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// check that we are messaging the correct node with the right message
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID, st.ActivityID)
	require.Equal(t, a, st.NodeID)
	require.True(t, key.Equal(target, st.Target))
	require.Equal(t, now.Add(cfg.RequestTimeout), st.Deadline)
	require.Equal(t, now, st.Stats.Start)
	require.Equal(t, 1, st.Stats.Requests)
	require.Equal(t, 0, st.Stats.Success)

	// advancing now reports that the query is waiting for a response but its underlying query still has capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)
	stw := state.(*StateQueryWaitingWithCapacity)
	require.Equal(t, 1, stw.Stats.Requests)
	require.Equal(t, 0, st.Stats.Success)
}

// TestQuerySendMessageCarriesDeadline checks that the send message state reports the deadline the
// request should complete by.
func TestQuerySendMessageCarriesDeadline(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100)
	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)
	cfg := DefaultQueryConfig()

	self := tiny.NewNode(0)
	msg := tiny.Message{Content: "store this"}
	qry, err := NewQuery(self, coordt.ActivityID("test"), target, msg, iter, []tiny.Node{a}, cfg)
	require.NoError(t, err)

	state := qry.Advance(ctx, now, &EventQueryPoll{})
	st, ok := state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, now.Add(cfg.RequestTimeout), st.Deadline)
}

// TestQueryTimesOutAtDeadline checks that a query passing its own deadline while still waiting for a
// response stops and reports StateQueryTimeout, and that the timeout is sticky.
func TestQueryTimesOutAtDeadline(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100)
	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Timeout = 3 * time.Minute
	// the request outlives the query so it is still waiting when the query's own deadline passes
	cfg.RequestTimeout = time.Hour

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a}, cfg)
	require.NoError(t, err)

	// the query contacts the seed, which starts its overall deadline
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// before the deadline the query is still waiting for a response
	state = qry.Advance(ctx, now.Add(cfg.Timeout-time.Second), &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// once the deadline passes the query stops and reports a timeout
	state = qry.Advance(ctx, now.Add(cfg.Timeout).Add(1), &EventQueryPoll{})
	require.IsType(t, &StateQueryTimeout{}, state)

	// the timeout is sticky
	state = qry.Advance(ctx, now.Add(cfg.Timeout).Add(1), &EventQueryPoll{})
	require.IsType(t, &StateQueryTimeout{}, state)
}

func TestQueryFindCloserNearest(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000011)
	far := tiny.NewNode(0b11011011)
	near := tiny.NewNode(0b00000110)

	// ensure near is nearer to target than far is
	require.Less(t, target.Xor(near.Key()), target.Xor(far.Key()))

	// knownNodes are in "random" order with furthest before nearest
	knownNodes := []tiny.Node{
		far,
		near,
	}
	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is message the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// check that we are contacting the nearest node first
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, near, st.NodeID)
}

func TestQueryCancelFinishesQuery(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	// one known node to start with
	knownNodes := []tiny.Node{a}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is request to send a message to the node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	now = now.Add(time.Second)

	// cancel the query
	state = qry.Advance(ctx, now, &EventQueryCancel{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, stf.Stats.Requests)

	// no successful responses were received before query was cancelled
	require.Equal(t, 0, stf.Stats.Success)

	// no failed responses were received before query was cancelled
	require.Equal(t, 0, stf.Stats.Failure)

	// query should have an end time
	require.Equal(t, now, stf.Stats.End)
}

func TestQueryNoClosest(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000011)

	// no known nodes to start with
	knownNodes := []tiny.Node{}

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	now := epoch
	cfg := DefaultQueryConfig()

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// query is finished because there were no nodes to contat
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])

	// no requests were made
	require.Equal(t, 0, stf.Stats.Requests)

	// no successful responses were received before query was cancelled
	require.Equal(t, 0, stf.Stats.Success)

	// no failed responses were received before query was cancelled
	require.Equal(t, 0, stf.Stats.Failure)

	// query should have an end time
	require.Equal(t, now, stf.Stats.End)
}

func TestQueryWaitsAtCapacity(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	// one known node to start with
	knownNodes := []tiny.Node{a, b, c}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is request to send a message to the node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)
	require.Equal(t, 1, st.Stats.Requests)

	// advancing sends the message to the next node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)
	require.Equal(t, 2, st.Stats.Requests)

	// advancing now reports that the query is waiting at capacity since there are 2 messages in flight
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	stw := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, 2, stw.Stats.Requests)
}

func TestQueryTimedOutNodeMakesCapacity(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	// knownNodes are in "random" order
	knownNodes := []tiny.Node{b, c, a, d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.RequestTimeout = 3 * time.Minute
	cfg.Concurrency = len(knownNodes) - 1 // one less than the number of initial nodes

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)
	stwm := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 1, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// advance time by one minute
	now = now.Add(time.Minute)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)
	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 2, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// advance time by one minute
	now = now.Add(time.Minute)

	// while the query has capacity the query should contact the second nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)
	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 3, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// advance time by one minute
	now = now.Add(time.Minute)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stwa := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, 3, stwa.Stats.Requests)
	require.Equal(t, 0, stwa.Stats.Success)
	require.Equal(t, 0, stwa.Stats.Failure)

	// advance time by another minute, now at 4 minutes, first node connection attempt should now time out
	now = now.Add(time.Minute)

	// the first node request should have timed out, making capacity for the last node to attempt connection
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, d, st.NodeID)

	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 4, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 1, stwm.Stats.Failure)

	// advance time by another minute, now at 5 minutes, second node connection attempt should now time out
	now = now.Add(time.Minute)

	// advancing now makes more capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	stww := state.(*StateQueryWaitingWithCapacity)
	require.Equal(t, 4, stww.Stats.Requests)
	require.Equal(t, 0, stww.Stats.Success)
	require.Equal(t, 2, stww.Stats.Failure)
}

func TestQueryFindCloserResponseMakesCapacity(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	// knownNodes are in "random" order
	knownNodes := []tiny.Node{b, c, a, d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes) - 1 // one less than the number of initial nodes

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)
	stwm := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 1, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)
	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 2, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// while the query has capacity the query should contact the second nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)
	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 3, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was contacted successfully, now node d can be contacted
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, d, st.NodeID)
	stwm = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 4, stwm.Stats.Requests)
	require.Equal(t, 1, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// the query should be at capacity again
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stwa := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, 4, stwa.Stats.Requests)
	require.Equal(t, 1, stwa.Stats.Success)
	require.Equal(t, 0, stwa.Stats.Failure)
}

func TestQueryCloserNodesAreAddedToIteration(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	// one known node to start with
	knownNodes := []tiny.Node{d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, d, st.NodeID)

	// advancing reports query has capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that first node was contacted successfully, with closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: d,
		CloserNodes: []tiny.Node{
			b,
			a,
		},
	})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// query should contact the next nearest uncontacted node
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)
}

func TestQueryCloserNodesIgnoresDuplicates(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	// one known node to start with
	knownNodes := []tiny.Node{d, a}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// next the query attempts to contact second nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, d, st.NodeID)

	// advancing reports query has no capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that second node was contacted successfully, with closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: d,
		CloserNodes: []tiny.Node{
			b,
			a,
		},
	})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// query should contact the next nearest uncontacted node, which is b
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)
}

func TestQueryCancelFinishesIteration(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	// one known node to start with
	knownNodes := []tiny.Node{a}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// cancel the query so it is now finished
	state = qry.Advance(ctx, now, &EventQueryCancel{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 0, stf.Stats.Success)
}

func TestQueryFinishedIgnoresLaterEvents(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	// one known node to start with
	knownNodes := []tiny.Node{b}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// cancel the query so it is now finished
	state = qry.Advance(ctx, now, &EventQueryCancel{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	// no successes
	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, stf.Stats.Requests)
	require.Equal(t, 0, stf.Stats.Success)
	require.Equal(t, 0, stf.Stats.Failure)

	// notify query that second node was contacted successfully, with closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      b,
		CloserNodes: []tiny.Node{a},
	})

	// query remains finished
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	// still no successes since contact message was after query had been cancelled
	stf = state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, stf.Stats.Requests)
	require.Equal(t, 0, stf.Stats.Success)
	require.Equal(t, 0, stf.Stats.Failure)
}

func TestQueryWithCloserIterIgnoresMessagesFromUnknownNodes(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	// one known node to start with
	knownNodes := []tiny.Node{c}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)
	stwm := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, 1, stwm.Stats.Requests)
	require.Equal(t, 0, stwm.Stats.Success)
	require.Equal(t, 0, stwm.Stats.Failure)

	// notify query that second node was contacted successfully, with closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      b,
		CloserNodes: []tiny.Node{a},
	})

	// query ignores message from unknown node
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	stwc := state.(*StateQueryWaitingWithCapacity)
	require.Equal(t, 1, stwc.Stats.Requests)
	require.Equal(t, 0, stwc.Stats.Success)
	require.Equal(t, 0, stwc.Stats.Failure)
}

func TestQueryWithCloserIterFinishesWhenNumResultsReached(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// one known node to start with
	knownNodes := []tiny.Node{a, b, c, d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 4
	cfg.NumResults = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// contact first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// contact second node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// notify query that first node was contacted successfully
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: a,
	})

	// query attempts to contact third node
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)

	// notify query that second node was contacted successfully
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: b,
	})

	// query has finished since it contacted the NumResults closest nodes
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 2, len(stf.ClosestNodes))
}

func TestQueryWithCloserIterContinuesUntilNumResultsReached(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	// one known node to start with, the furthesr
	knownNodes := []tiny.Node{c}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 4
	cfg.NumResults = 2

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// contact first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)

	// notify query that node was contacted successfully and tell it about
	// a closer one
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      c,
		CloserNodes: []tiny.Node{b},
	})

	// query attempts to contact second node
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// notify query that node was contacted successfully and tell it about
	// a closer one
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      b,
		CloserNodes: []tiny.Node{a},
	})

	// query has seen enough successful contacts but there are still
	// closer nodes that have not been contacted, so query attempts
	// to contact third node
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// notify query that second node was contacted successfully
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: a,
	})

	// query has finished since it contacted the NumResults closest nodes
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 3, stf.Stats.Success)
}

func TestQueryNotContactedMakesCapacity(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	knownNodes := []tiny.Node{a, b, c, d}
	iter := NewSequentialIter[tiny.Key, tiny.Node]()

	now := epoch
	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes) - 1 // one less than the number of initial nodes

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// while the query has capacity the query should contact the second nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was not contacted, now node d can be contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, d, st.NodeID)

	// the query should be at capacity again
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
}

func TestFindCloserQueryAllNotContactedFinishes(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	// knownNodes are in "random" order
	knownNodes := []tiny.Node{a, b, c}

	now := epoch

	iter := NewSequentialIter[tiny.Key, tiny.Node]()

	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes) // allow all to be contacted at once

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// while the query has capacity the query should contact the third nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that second node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: b})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that third node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: c})

	// query has finished since it contacted all possible nodes
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 0, stf.Stats.Success)
}

func TestQueryAllContactedFinishes(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	knownNodes := []tiny.Node{a, b, c}

	now := epoch

	iter := NewSequentialIter[tiny.Key, tiny.Node]()

	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes)    // allow all to be contacted at once
	cfg.NumResults = len(knownNodes) + 1 // one more than the size of the network

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// while the query has capacity the query should contact the third nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was contacted successfully, but no closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that second node was contacted successfully, but no closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: b})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that third node was contacted successfully, but no closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: c})

	// query has finished since it contacted all possible nodes, even though it didn't
	// reach the desired NumResults
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 3, stf.Stats.Success)
}

func TestQueryNeverMessagesSelf(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	// one known node to start with
	knownNodes := []tiny.Node{b}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	activityID := coordt.ActivityID("test")

	self := a
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// notify query that first node was contacted successfully, with closer nodes
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      b,
		CloserNodes: []tiny.Node{a},
	})

	// query is finished since it can't contact self
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	// one successful message
	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, stf.Stats.Requests)
	require.Equal(t, 1, stf.Stats.Success)
	require.Equal(t, 0, stf.Stats.Failure)
}

func TestQueryMessagesNearest(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000011)
	far := tiny.NewNode(0b11011011)
	near := tiny.NewNode(0b00000110)

	// ensure near is nearer to target than far is
	require.Less(t, target.Xor(near.Key()), target.Xor(far.Key()))

	// knownNodes are in "random" order with furthest before nearest
	knownNodes := []tiny.Node{
		far,
		near,
	}
	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	msg := tiny.Message{Content: "msg"}
	qry, err := NewQuery(self, activityID, target, msg, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is message the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// check that we are contacting the nearest node first
	st := state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.Equal(t, near, st.NodeID)
}

func TestQueryMessageResponseMakesCapacity(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// ensure the order of the known nodes
	require.True(t, target.Xor(a.Key()).Compare(target.Xor(b.Key())) == -1)
	require.True(t, target.Xor(b.Key()).Compare(target.Xor(c.Key())) == -1)
	require.True(t, target.Xor(c.Key()).Compare(target.Xor(d.Key())) == -1)

	// knownNodes are in "random" order
	knownNodes := []tiny.Node{b, c, a, d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes) - 1 // one less than the number of initial nodes

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	msg := tiny.Message{Content: "msg"}
	qry, err := NewQuery(self, activityID, target, msg, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)
	st := state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.Equal(t, a, st.NodeID)
	require.Equal(t, 1, st.Stats.Requests)
	require.Equal(t, 0, st.Stats.Success)
	require.Equal(t, 0, st.Stats.Failure)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)
	st = state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.Equal(t, b, st.NodeID)
	require.Equal(t, 2, st.Stats.Requests)
	require.Equal(t, 0, st.Stats.Success)
	require.Equal(t, 0, st.Stats.Failure)

	// while the query has capacity the query should contact the second nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)
	st = state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.Equal(t, c, st.NodeID)
	require.Equal(t, 3, st.Stats.Requests)
	require.Equal(t, 0, st.Stats.Success)
	require.Equal(t, 0, st.Stats.Failure)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was contacted successfully, now node d can be contacted
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)
	st = state.(*StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message])
	require.Equal(t, d, st.NodeID)
	require.Equal(t, 4, st.Stats.Requests)
	require.Equal(t, 1, st.Stats.Success)
	require.Equal(t, 0, st.Stats.Failure)

	// the query should be at capacity again
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stwa := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, 4, stwa.Stats.Requests)
	require.Equal(t, 1, stwa.Stats.Success)
	require.Equal(t, 0, stwa.Stats.Failure)
}

func TestQueryAllNotContactedFinishes(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16

	// knownNodes are in "random" order
	knownNodes := []tiny.Node{a, b, c}

	now := epoch

	iter := NewSequentialIter[tiny.Key, tiny.Node]()

	cfg := DefaultQueryConfig()
	cfg.Concurrency = len(knownNodes) // allow all to be contacted at once

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	msg := tiny.Message{Content: "msg"}
	qry, err := NewQuery(self, activityID, target, msg, iter, knownNodes, cfg)
	require.NoError(t, err)

	// first thing the new query should do is contact the nearest node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// while the query has capacity the query should contact the next nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// while the query has capacity the query should contact the third nearest node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQuerySendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// the query should be at capacity
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)

	// notify query that first node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that second node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: b})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// notify query that third node was not contacted
	state = qry.Advance(ctx, now, &EventQueryNodeFailure[tiny.Key, tiny.Node]{NodeID: c})

	// query has finished since it contacted all possible nodes
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 0, stf.Stats.Success)
	require.Equal(t, 3, stf.Stats.Failure)
}

func TestFindCloserQueryIncludesPartialClosestNodesWhenCancelled(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// one known node to start with
	knownNodes := []tiny.Node{a, b, c, d}

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 4
	cfg.NumResults = 4

	activityID := coordt.ActivityID("test")

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, activityID, target, iter, knownNodes, cfg)
	require.NoError(t, err)

	// contact first node
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st := state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, a, st.NodeID)

	// contact second node
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, b, st.NodeID)

	// notify query that first node was contacted successfully
	state = qry.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID: a,
	})

	// query attempts to contact third node
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StateQueryFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, c, st.NodeID)

	// cancel query
	state = qry.Advance(ctx, now, &EventQueryCancel{})

	// query has finished
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, len(stf.ClosestNodes))
}

// epoch is the base instant for tests. State machines take the current time as a
// parameter, so tests move time by passing a later instant rather than by advancing a clock.
var epoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func TestQueryReportsNextDue(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 1

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a, b}, cfg)
	require.NoError(t, err)

	// contacting the first node sets its request deadline
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// at capacity, so the next thing that can happen without a response is that
	// request timing out
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stac := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, now.Add(cfg.RequestTimeout), stac.NextDue)

	// a response frees capacity and the second node is contacted a minute later,
	// so the reported time follows the request that is still outstanding
	later := now.Add(time.Minute)
	state = qry.Advance(ctx, later, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: a})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	state = qry.Advance(ctx, later, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stac = state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, later.Add(cfg.RequestTimeout), stac.NextDue)
}

func TestQueryReportsEarliestNodeDeadline(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a, b}, cfg)
	require.NoError(t, err)

	// contact the first node, then the second a minute later, so the two have
	// different request deadlines
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	later := now.Add(time.Minute)
	state = qry.Advance(ctx, later, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the reported time is the earlier of the two, not the most recent
	state = qry.Advance(ctx, later, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stac := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, now.Add(cfg.RequestTimeout), stac.NextDue)
}

func TestQueryReportsNoNextDueWhenNothingOutstanding(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000011)

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{}, cfg)
	require.NoError(t, err)

	// a query with no nodes to contact finishes rather than waiting, so it never
	// reports a due time
	state := qry.Advance(ctx, epoch, &EventQueryPoll{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
	require.True(t, qry.nextDue.IsZero())
}

// TestQueryReportsNextDueAcrossIterationOrder checks that the reported time is the
// earliest request deadline rather than the deadline of the first node the query
// walks past. A node learned from a response sorts by its distance to the target,
// so it can sit ahead of a node that was contacted earlier and expires sooner.
func TestQueryReportsNextDueAcrossIterationOrder(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	near := tiny.NewNode(0b00000010) // 2, xor 3
	mid := tiny.NewNode(0b00010000)  // 16, xor 17
	far := tiny.NewNode(0b10000000)  // 128, xor 129

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.Concurrency = 2

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{mid, far}, cfg)
	require.NoError(t, err)

	// contact both seeds, so each carries a deadline of now + RequestTimeout
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, mid, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, far, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	// a minute later the far node answers with a closer one, which is contacted
	// straight away and so carries a later deadline than the mid node
	later := now.Add(time.Minute)
	state = qry.Advance(ctx, later, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      far,
		CloserNodes: []tiny.Node{near},
	})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, near, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	// the query now walks near before mid, but mid is the one that expires first
	state = qry.Advance(ctx, later, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingAtCapacity{}, state)
	stac := state.(*StateQueryWaitingAtCapacity)
	require.Equal(t, now.Add(cfg.RequestTimeout), stac.NextDue)
}

// TestQueryLateResponseCountsOneOutcome checks that a request answered after it has passed
// its deadline is counted once, as the success it turned out to be, rather than as both a
// failure and a success.
func TestQueryLateResponseCountsOneOutcome(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.RequestTimeout = 3 * time.Minute

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a}, cfg)
	require.NoError(t, err)

	// the only known node is contacted, which is the one request this query makes
	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, 1, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).Stats.Requests)

	// the node does not answer within the request timeout, so it is counted a failure
	now = now.Add(cfg.RequestTimeout + time.Second)
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
	stf := state.(*StateQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, 1, stf.Stats.Requests)
	require.Equal(t, 0, stf.Stats.Success)
	require.Equal(t, 1, stf.Stats.Failure)
}

// TestQueryLateResponseStaysCountedAsFailure checks that a node answering after its request
// has passed its deadline leaves that request counted as the failure it was, rather than
// counting it a second time as a success.
func TestQueryLateResponseStaysCountedAsFailure(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.RequestTimeout = 3 * time.Minute

	// a second node keeps the query running after the first has timed out
	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a, b}, cfg)
	require.NoError(t, err)

	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, a, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, b, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	// neither answers in time, so both requests are counted failures
	now = now.Add(cfg.RequestTimeout + time.Second)
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, 2, state.(*StateQueryFinished[tiny.Key, tiny.Node]).Stats.Failure)

	// a query that has finished no longer accounts for anything, so this is checked on a
	// query still running: repeat with only the first node timing out
	iter2 := NewClosestNodesIter[tiny.Key, tiny.Node](target)
	qry2, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter2, []tiny.Node{a, b}, cfg)
	require.NoError(t, err)

	now = epoch
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the second request is sent a minute later, so it outlives the first node's deadline
	now = epoch.Add(time.Minute)
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the first node passes its deadline and is counted a failure
	now = epoch.Add(cfg.RequestTimeout + time.Second)
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)
	stw := state.(*StateQueryWaitingWithCapacity)
	require.Equal(t, 2, stw.Stats.Requests)
	require.Equal(t, 0, stw.Stats.Success)
	require.Equal(t, 1, stw.Stats.Failure)

	// it then answers anyway, which leaves the counters alone: the request had already
	// failed against its deadline and is not counted a second time
	state = qry2.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: a})
	stats := queryStats(t, state)
	require.Equal(t, 2, stats.Requests)
	require.Equal(t, 0, stats.Success)
	require.Equal(t, 1, stats.Failure)
}

// TestQueryLateResponseMarksNodeGood checks that a node answering after its request has
// passed its deadline is treated as a usable node rather than a lost one, so that it can be
// returned in the query result and the nodes it reports are followed.
func TestQueryLateResponseMarksNodeGood(t *testing.T) {
	ctx := context.Background()

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	now := epoch

	iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)

	cfg := DefaultQueryConfig()
	cfg.RequestTimeout = 3 * time.Minute

	self := tiny.NewNode(0)
	qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter, []tiny.Node{a}, cfg)
	require.NoError(t, err)

	state := qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the node does not answer within its deadline, so the query gives up on it
	now = now.Add(cfg.RequestTimeout + time.Second)
	state = qry.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
	require.Empty(t, state.(*StateQueryFinished[tiny.Key, tiny.Node]).ClosestNodes)

	// a query that has finished ignores everything, so the same is checked on one still
	// running, where a second node holds the query open
	iter2 := NewClosestNodesIter[tiny.Key, tiny.Node](target)
	qry2, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](self, coordt.ActivityID("test"), target, iter2, []tiny.Node{a, b}, cfg)
	require.NoError(t, err)

	now = epoch
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	now = epoch.Add(time.Minute)
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)

	// the first node passes its deadline and the query gives up on it
	now = epoch.Add(cfg.RequestTimeout + time.Second)
	state = qry2.Advance(ctx, now, &EventQueryPoll{})
	require.IsType(t, &StateQueryWaitingWithCapacity{}, state)

	// it then answers, reporting a node the query has not seen, which the query goes on to
	// contact
	c := tiny.NewNode(0b00000010) // 2
	state = qry2.Advance(ctx, now, &EventQueryNodeResponse[tiny.Key, tiny.Node]{
		NodeID:      a,
		CloserNodes: []tiny.Node{c},
	})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, c, state.(*StateQueryFindCloser[tiny.Key, tiny.Node]).NodeID)

	// once the query finishes, the late answering node is among the nodes it reports
	state = qry2.Advance(ctx, now, &EventQueryCancel{})
	require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
	require.Contains(t, state.(*StateQueryFinished[tiny.Key, tiny.Node]).ClosestNodes, a)
}

// queryStats returns the statistics carried by a query state.
func queryStats(t *testing.T, state QueryState) QueryStats {
	t.Helper()
	switch st := state.(type) {
	case *StateQueryFindCloser[tiny.Key, tiny.Node]:
		return st.Stats
	case *StateQueryWaitingWithCapacity:
		return st.Stats
	case *StateQueryWaitingAtCapacity:
		return st.Stats
	case *StateQueryFinished[tiny.Key, tiny.Node]:
		return st.Stats
	default:
		t.Fatalf("state carries no stats: %T", state)
		return QueryStats{}
	}
}

// TestQueryFinishedReportsCancelled checks that a finished query reports Cancelled only when it
// finished because of EventQueryCancel, and that the flag is sticky in the same way finishing is.
func TestQueryFinishedReportsCancelled(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	const timeout = 3 * time.Minute

	type step struct {
		at time.Duration // offset from epoch at which the event is applied
		ev QueryEvent
	}

	poll := func(at time.Duration) step { return step{at: at, ev: &EventQueryPoll{}} }
	cancel := func(at time.Duration) step { return step{at: at, ev: &EventQueryCancel{}} }
	respond := func(n tiny.Node) step {
		return step{ev: &EventQueryNodeResponse[tiny.Key, tiny.Node]{NodeID: n}}
	}

	testCases := []struct {
		name          string
		numResults    int
		steps         []step
		wantTimeout   bool
		wantCancelled bool
		wantClosest   []tiny.Node
	}{
		{
			name:          "cancel before any response",
			numResults:    2,
			steps:         []step{poll(0), cancel(0)},
			wantCancelled: true,
			wantClosest:   []tiny.Node{},
		},
		{
			name:          "cancel after one response",
			numResults:    2,
			steps:         []step{poll(0), respond(a), cancel(0)},
			wantCancelled: true,
			wantClosest:   []tiny.Node{a},
		},
		{
			name:          "cancelled is sticky",
			numResults:    2,
			steps:         []step{poll(0), respond(a), cancel(0), respond(b)},
			wantCancelled: true,
			wantClosest:   []tiny.Node{a},
		},
		{
			name:          "converged",
			numResults:    2,
			steps:         []step{poll(0), respond(a), respond(b)},
			wantCancelled: false,
			wantClosest:   []tiny.Node{a, b},
		},
		{
			name:          "converged is sticky",
			numResults:    2,
			steps:         []step{poll(0), respond(a), respond(b), poll(0)},
			wantCancelled: false,
			wantClosest:   []tiny.Node{a, b},
		},
		{
			name:          "cancel after converged",
			numResults:    2,
			steps:         []step{poll(0), respond(a), respond(b), cancel(0)},
			wantCancelled: false,
			wantClosest:   []tiny.Node{a, b},
		},
		{
			name:          "ran out of nodes",
			numResults:    3,
			steps:         []step{poll(0), respond(a), respond(b)},
			wantCancelled: false,
			wantClosest:   []tiny.Node{a, b},
		},
		{
			name:        "cancel after timeout",
			numResults:  2,
			steps:       []step{poll(0), poll(timeout + time.Second), cancel(timeout + time.Second)},
			wantTimeout: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			cfg := DefaultQueryConfig()
			cfg.Concurrency = 1
			cfg.NumResults = tc.numResults
			cfg.Timeout = timeout
			cfg.RequestTimeout = time.Hour

			iter := NewClosestNodesIter[tiny.Key, tiny.Node](target)
			qry, err := NewFindCloserQuery[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), coordt.ActivityID("test"), target, iter, []tiny.Node{a, b}, cfg)
			require.NoError(t, err)

			var state QueryState
			for _, s := range tc.steps {
				state = qry.Advance(ctx, epoch.Add(s.at), s.ev)
			}

			if tc.wantTimeout {
				require.IsType(t, &StateQueryTimeout{}, state)
				return
			}

			require.IsType(t, &StateQueryFinished[tiny.Key, tiny.Node]{}, state)
			st := state.(*StateQueryFinished[tiny.Key, tiny.Node])
			require.Equal(t, tc.wantCancelled, st.Cancelled)
			require.Equal(t, tc.wantClosest, st.ClosestNodes)
		})
	}
}

// keyCountingNode is a node that counts the calls made to its Key method.
type keyCountingNode struct {
	tiny.Node
	calls *int
}

func (n keyCountingNode) Key() tiny.Key {
	*n.calls++
	return n.Node.Key()
}

// TestQueryKeyCalls checks how many times a query computes a node's key when it is created and
// when it handles a response, since a driver's key may be costly to compute.
func TestQueryKeyCalls(t *testing.T) {
	ctx := context.Background()
	target := tiny.Key(0b00000001)

	calls := 0
	node := func(k tiny.Key) keyCountingNode {
		return keyCountingNode{Node: tiny.NewNode(k), calls: &calls}
	}
	self := node(0b10000000)
	a := node(0b00001000)
	b := node(0b00000100)
	c := node(0b00000010)
	d := node(0b00000011)

	// one call for self, one for each seed node to exclude self, and one to add a to the iterator
	iter := NewClosestNodesIter[tiny.Key, keyCountingNode](target)
	qry, err := NewFindCloserQuery[tiny.Key, keyCountingNode, coordt.NoMessage[tiny.Key, keyCountingNode]](self, coordt.ActivityID("test"), target, iter, []keyCountingNode{a, self}, DefaultQueryConfig())
	require.NoError(t, err)
	require.Equal(t, 4, calls)

	// contacting a node computes no key
	calls = 0
	state := qry.Advance(ctx, epoch, &EventQueryPoll{})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, keyCountingNode]{}, state)
	require.Equal(t, 0, calls)

	// one call to find the responding node, then for each closer node one call to exclude self
	// and one to add it to the iterator; self is excluded after its first call
	calls = 0
	state = qry.Advance(ctx, epoch, &EventQueryNodeResponse[tiny.Key, keyCountingNode]{
		NodeID:      a,
		CloserNodes: []keyCountingNode{b, c, d, self},
	})
	require.IsType(t, &StateQueryFindCloser[tiny.Key, keyCountingNode]{}, state)
	require.Equal(t, 8, calls)
}
