package publish

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/key"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

// Assert that Pool implements the common state machine interface
var _ coordt.StateMachine[PoolEvent, PoolState] = (*Pool[tiny.Key, tiny.Node, tiny.Message])(nil)

func TestPoolConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		require.NoError(t, cfg.Validate())
	})

	t.Run("concurrency is positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Concurrency = 0
		require.Error(t, cfg.Validate())
	})

	t.Run("follow up config is not nil", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.FollowUp = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("tracer is not nil", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Tracer = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("optimistic config is not nil", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Optimistic = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("optimistic config is valid", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Optimistic.ReplicationFactor = 0
		require.Error(t, cfg.Validate())
	})
}

func TestPoolStopWhenNoQueries(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	state := p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)
}

func TestPoolFollowUpLifecycle(t *testing.T) {
	// This test attempts to cover the whole lifecycle of
	// a follow-up publish operation.
	//
	// We have a network of three peers: a, b, and, c
	// First, we query all three while peer c fails to respond
	// Second, we store the record with the remaining a and b, while b fails to respond

	ctx := context.Background()
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00000011) // 3
	c := tiny.NewNode(0b00000010) // 2

	activityID := coordt.ActivityID("test")

	state := p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		Target:     target,
		Message:    msg,
		Seed:       []tiny.Node{a},
	})

	// the query should attempt to contact the node it was given
	st, ok := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok)

	require.Equal(t, activityID, st.ActivityID)   // the query should be the one just added
	require.Equal(t, a, st.NodeID)                // the query should attempt to contact the node it was given
	require.True(t, key.Equal(target, st.Target)) // with the correct target

	// polling the state machine returns waiting
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)

	// notify pool that the node was contacted successfully
	// with a single closer node.
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  activityID,
		Target:      target,
		NodeID:      a,
		CloserNodes: []tiny.Node{a, b},
	})

	// the query should attempt to contact the single closer node it has found
	st, ok = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)

	require.Equal(t, activityID, st.ActivityID)   // the query should be the same
	require.Equal(t, b, st.NodeID)                // the query should attempt to contact the newly discovered node
	require.True(t, key.Equal(target, st.Target)) // with the correct target

	// notify pool that the node was contacted successfully
	// with no new node.
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  activityID,
		Target:      target,
		NodeID:      b,
		CloserNodes: []tiny.Node{b, c}, // returns additional node
	})

	// the query should attempt to contact the newly closer node it has found
	st, ok = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok)

	require.Equal(t, activityID, st.ActivityID)   // the query should be the same
	require.Equal(t, c, st.NodeID)                // the query should attempt to contact the newly discovered node
	require.True(t, key.Equal(target, st.Target)) // with the correct target

	// this last node times out -> start contacting the other two
	timeoutErr := fmt.Errorf("timeout")
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesFailure[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		NodeID:     c,
		Target:     target,
		Error:      timeoutErr,
	})

	// This means we should start the follow-up phase
	srState, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)

	require.Equal(t, activityID, srState.ActivityID)
	firstContactedNode := srState.NodeID
	require.True(t, a == srState.NodeID || b == srState.NodeID) // we should contact either node - there's no inherent order
	require.Equal(t, msg.Content, srState.Message.Content)

	// polling the state machine should trigger storing the record with
	// the second node
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)

	require.Equal(t, activityID, srState.ActivityID)
	require.True(t, a == srState.NodeID || b == srState.NodeID) // we should contact either node - there's no inherent order
	require.NotEqual(t, firstContactedNode, srState.NodeID)     // should be the other one now
	require.Equal(t, msg.Content, srState.Message.Content)

	// since we have two requests in-flight, polling should return a waiting state machine
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)

	// first response from storing the record comes back
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		NodeID:     a,
		Request:    msg,
	})
	require.IsType(t, &StatePoolWaiting{}, state)

	// second response from storing the record comes back and it failed!
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		NodeID:     b,
		Request:    msg,
		Error:      timeoutErr,
	})

	// since we have contacted all nodes we knew, the publish has finished
	finishState, ok := state.(*StatePoolPublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)

	require.Equal(t, activityID, finishState.ActivityID)
	require.Len(t, finishState.Contacted, 2)
	require.Len(t, finishState.Errors, 1)
	require.Equal(t, finishState.Errors[b.String()].Node, b)
	require.Equal(t, finishState.Errors[b.String()].Err, timeoutErr)

	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)

	require.Nil(t, p.pubIndex[activityID]) // should have been removed
}

// TestPoolCarriesDeadline checks that the request deadline survives the pool's translation of a
// publish state into a pool state, on both the find closer and store record states.
func TestPoolCarriesDeadline(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100)
	activityID := coordt.ActivityID("test")

	wantDeadline := epoch.Add(cfg.FollowUp.RequestTimeout)

	state := p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		Target:     target,
		Message:    msg,
		Seed:       []tiny.Node{a},
	})
	fc, ok := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, wantDeadline, fc.Deadline)

	// the node knows of no closer node, which ends the query and begins the store phase
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  activityID,
		Target:      target,
		NodeID:      a,
		CloserNodes: []tiny.Node{a},
	})
	sr, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, wantDeadline, sr.Deadline)
}

// TestPoolStopsNamedPublish checks that the pool delivers a stop to the publish the event
// names and drops it once it reports that it was stopped.
func TestPoolStopsNamedPublish(t *testing.T) {
	msg := tiny.Message{Content: "store this"}
	activityID := coordt.ActivityID("test")
	target := tiny.Key(0b00000001)
	node := tiny.NewNode(0b00000100)

	testCases := []struct {
		name      string
		start     PoolEvent
		wantStart any // the state the start event returns
	}{
		{
			name: "static",
			start: &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
				ActivityID: activityID,
				Target:     target,
				Message:    msg,
				Nodes:      []tiny.Node{node},
				Quorum:     1,
			},
			wantStart: &StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]{},
		},
		{
			name: "follow up",
			start: &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
				ActivityID: activityID,
				Target:     target,
				Message:    msg,
				Seed:       []tiny.Node{node},
			},
			wantStart: &StatePoolFindCloser[tiny.Key, tiny.Node]{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), DefaultPoolConfig())
			require.NoError(t, err)

			state := p.Advance(ctx, epoch, tc.start)
			require.IsType(t, tc.wantStart, state)

			state = p.Advance(ctx, epoch, &EventPoolStopPublish{ActivityID: activityID})

			st, ok := state.(*StatePoolPublishFailure)
			require.True(t, ok, "state is %T", state)
			require.Equal(t, activityID, st.ActivityID)
			require.ErrorIs(t, st.Error, ErrPublishStopped)

			require.Nil(t, p.pubIndex[activityID]) // should have been removed

			state = p.Advance(ctx, epoch, &EventPoolPoll{})
			require.IsType(t, &StatePoolIdle{}, state)
		})
	}
}

// TestPoolHoldsPublishesAtConcurrency checks that a publish started while the pool is at its
// concurrency limit is held until a running publish finishes, then started in turn.
func TestPoolHoldsPublishesAtConcurrency(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)

	first := coordt.ActivityID("first")
	second := coordt.ActivityID("second")

	nodeA := tiny.NewNode(0b00000100)
	nodeB := tiny.NewNode(0b00000110)

	// the first publish starts and asks to store with its only node, filling the single slot
	state := p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		Target:     target,
		Message:    msg,
		Nodes:      []tiny.Node{nodeA},
		Quorum:     1,
	})
	srState, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, srState.ActivityID)

	// the second publish is held: with the slot full the pool has nothing to hand out
	state = p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: second,
		Target:     target,
		Message:    msg,
		Nodes:      []tiny.Node{nodeB},
		Quorum:     1,
	})
	require.IsType(t, &StatePoolWaiting{}, state)

	// polling does not start the held publish while the first is still running
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)

	// the first publish's store lands, so it finishes and frees the slot
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		NodeID:     nodeA,
		Request:    msg,
	})
	fnState, ok := state.(*StatePoolPublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, fnState.ActivityID)

	// with the slot free the held publish is started and asks to store with its own node
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, srState.ActivityID)
	require.Equal(t, nodeB, srState.NodeID)
}

// TestPoolReportsFailureToStartPublish checks that a start the pool cannot turn into a running
// publish is reported as a failure rather than being dropped, so a waiter is not left hanging.
func TestPoolReportsFailureToStartPublish(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	activityID := coordt.ActivityID("test")

	// a network size of zero is invalid, so the optimistic publish cannot be created
	state := p.Advance(ctx, epoch, &EventPoolStartOptimistic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID:  activityID,
		Target:      tiny.Key(0b00000001),
		Message:     tiny.Message{Content: "store this"},
		Seed:        []tiny.Node{tiny.NewNode(0b00000100)},
		NetworkSize: 0,
	})

	fail, ok := state.(*StatePoolPublishFailure)
	require.True(t, ok, "state is %T", state)
	require.Equal(t, activityID, fail.ActivityID)
	require.Error(t, fail.Error)

	// nothing was held, so the pool is idle again
	require.Nil(t, p.pubIndex[activityID])
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)
}

// TestPoolConcurrentFollowUpsKeepSeparateResults checks that two follow up publishes running at
// once each finish with only the nodes they contacted, since each owns its own query rather than
// sharing one.
func TestPoolConcurrentFollowUpsKeepSeparateResults(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}

	first := coordt.ActivityID("first")
	second := coordt.ActivityID("second")

	seedA := tiny.NewNode(0b00000100)
	seedB := tiny.NewNode(0b00001000)

	// both publishes start and each contacts its own seed, since the limit allows two at once
	state := p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		Target:     tiny.Key(0b00000001),
		Message:    msg,
		Seed:       []tiny.Node{seedA},
	})
	fcState, ok := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, fcState.ActivityID)
	require.Equal(t, seedA, fcState.NodeID)

	state = p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: second,
		Target:     tiny.Key(0b00000010),
		Message:    msg,
		Seed:       []tiny.Node{seedB},
	})
	fcState, ok = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, fcState.ActivityID)
	require.Equal(t, seedB, fcState.NodeID)

	// the first publish's query settles on its seed, so it moves on to store with it
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  first,
		Target:      tiny.Key(0b00000001),
		NodeID:      seedA,
		CloserNodes: []tiny.Node{seedA},
	})
	srState, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, srState.ActivityID)
	require.Equal(t, seedA, srState.NodeID)

	// once its store lands the first publish finishes having contacted only its own seed
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		NodeID:     seedA,
		Request:    msg,
	})
	fnState, ok := state.(*StatePoolPublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, fnState.ActivityID)
	require.ElementsMatch(t, []tiny.Node{seedA}, fnState.Contacted)

	// the second publish, untouched by the first, settles on and stores with its own seed
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  second,
		Target:      tiny.Key(0b00000010),
		NodeID:      seedB,
		CloserNodes: []tiny.Node{seedB},
	})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, srState.ActivityID)
	require.Equal(t, seedB, srState.NodeID)

	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: second,
		NodeID:     seedB,
		Request:    msg,
	})
	fnState, ok = state.(*StatePoolPublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, fnState.ActivityID)
	require.ElementsMatch(t, []tiny.Node{seedB}, fnState.Contacted)
}

func TestPoolStateInterfaceConformance(t *testing.T) {
	states := []PoolState{
		&StatePoolIdle{},
		&StatePoolWaiting{},
		&StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]{},
		&StatePoolFindCloser[tiny.Key, tiny.Node]{},
		&StatePoolPublishFinished[tiny.Key, tiny.Node]{},
		&StatePoolPublishFailure{},
	}
	for _, st := range states {
		st.poolState() // drives test coverage
	}
}

// TestPoolReportsNextDue checks that the publish pool reports the due time of the query
// pool it delegates to while finding closer nodes, and reports the store request's deadline
// once it moves on to storing records.
func TestPoolReportsNextDue(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	activityID := coordt.ActivityID("test")

	state := p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		Target:     target,
		Message:    msg,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// while finding closer nodes the pool reports the deadline of the outstanding request
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, epoch.Add(cfg.FollowUp.RequestTimeout), state.(*StatePoolWaiting).NextDue)

	// the node responds with no closer node, ending the query and starting the
	// follow-up phase
	state = p.Advance(ctx, epoch, &EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  activityID,
		Target:      target,
		NodeID:      a,
		CloserNodes: []tiny.Node{a},
	})
	require.IsType(t, &StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// a store record request now carries a deadline, so the pool reports it
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, epoch.Add(cfg.FollowUp.RequestTimeout), state.(*StatePoolWaiting).NextDue)
}

// TestPoolAdvancesEveryPublish checks that a publish waiting on outstanding requests does
// not stop the pool producing work for another publish running alongside it.
func TestPoolAdvancesEveryPublish(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)

	first := coordt.ActivityID("first")
	second := coordt.ActivityID("second")

	// a static publish takes its seed nodes as work to do, with no query phase, so both
	// publishes can be driven to the point of waiting without involving the query pool
	state := p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		Target:     target,
		Message:    msg,
		Nodes:      []tiny.Node{tiny.NewNode(0b00000100), tiny.NewNode(0b00000101)},
		Quorum:     2,
	})
	srState, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, srState.ActivityID)
	firstContacted := srState.NodeID

	// the first publish's other node is contacted too, leaving it waiting on both
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, first, srState.ActivityID)

	// the second publish starts and contacts one of its two nodes, keeping the other to do
	state = p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: second,
		Target:     target,
		Message:    msg,
		Nodes:      []tiny.Node{tiny.NewNode(0b00000110), tiny.NewNode(0b00000111)},
		Quorum:     2,
	})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, srState.ActivityID)
	secondContacted := srState.NodeID

	// one of the first publish's records lands, which leaves it waiting on the other and
	// with nothing of its own to do
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first,
		NodeID:     firstContacted,
		Request:    msg,
	})

	// the pool should hand out the second publish's remaining node rather than report
	// that it is waiting on the first
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, second, srState.ActivityID)
	require.NotEqual(t, secondContacted, srState.NodeID)
}

// TestPoolReportsEarliestNextDueAcrossPublishes checks that when every publish is waiting the
// pool reports the earliest instant any of them could make progress, ignoring those with none.
func TestPoolReportsEarliestNextDueAcrossPublishes(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	target := tiny.Key(0b00000001)

	followUp := coordt.ActivityID("followup")
	static := coordt.ActivityID("static")

	// a follow up publish in its query phase waits on a request that carries a deadline
	state := p.Advance(ctx, epoch, &EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: followUp,
		Target:     target,
		Message:    msg,
		Seed:       []tiny.Node{tiny.NewNode(0b00000100)},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// a static publish waits on store record requests, which carry no deadline
	state = p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: static,
		Target:     target,
		Message:    msg,
		Nodes:      []tiny.Node{tiny.NewNode(0b00000110), tiny.NewNode(0b00000111)},
		Quorum:     2,
	})
	srState, ok := state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	staticContacted := srState.NodeID

	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	srState, ok = state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, static, srState.ActivityID)

	// one of the static publish's records lands, leaving every publish waiting
	state = p.Advance(ctx, epoch, &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: static,
		NodeID:     staticContacted,
		Request:    msg,
	})

	// the request deadline is the only instant at which the pool could make progress, so the
	// static publish having none must not mask it
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, epoch.Add(cfg.FollowUp.RequestTimeout), state.(*StatePoolWaiting).NextDue)
}

// advanceCounter counts the publish advances a pool makes through the spans each advance starts.
type advanceCounter struct {
	recorder *tracetest.SpanRecorder
	seen     int
}

func newAdvanceCounter(t *testing.T, cfg *PoolConfig) *advanceCounter {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })
	cfg.Tracer = tp.Tracer("")
	return &advanceCounter{recorder: recorder}
}

// since returns the number of publish advances made since it was last called.
func (c *advanceCounter) since() int {
	n := 0
	for _, s := range c.recorder.Ended() {
		if s.Name() == "Pool.advancePublish" {
			n++
		}
	}
	d := n - c.seen
	c.seen = n
	return d
}

// TestPoolAdvancesOnlyPublishesThatCanProgress checks that the pool advances a publish that has
// just sent a request or has been given an event, leaves a publish waiting on its requests alone
// until its earliest deadline, and advances it from that instant on.
func TestPoolAdvancesOnlyPublishesThatCanProgress(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2
	advances := newAdvanceCounter(t, cfg)
	requestTimeout := DefaultStaticConfig().RequestTimeout

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	a := tiny.NewNode(0b00000100)
	b := tiny.NewNode(0b00000110)

	state := p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "first", Message: msg, Nodes: []tiny.Node{a}, Quorum: 1})
	require.Equal(t, a, state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID)
	advances.since()

	// starting the second publish polls the first, which reports that it is waiting
	state = p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "second", Message: msg, Nodes: []tiny.Node{b}, Quorum: 1})
	require.Equal(t, b, state.(*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID)
	require.Equal(t, 2, advances.since())

	// the second publish, having just sent a request, is polled once more and then waits
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, 1, advances.since())

	// with both publishes waiting and nothing due, a poll advances neither
	state = p.Advance(ctx, epoch.Add(requestTimeout/2), &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, epoch.Add(requestTimeout), state.(*StatePoolWaiting).NextDue)
	require.Equal(t, 0, advances.since())

	// at the request deadline both are advanced, though neither request has yet passed it
	state = p.Advance(ctx, epoch.Add(requestTimeout), &EventPoolPoll{})
	require.IsType(t, &StatePoolWaiting{}, state)
	require.Equal(t, 2, advances.since())

	// a store landing for the second publish advances only that publish, which finishes
	state = p.Advance(ctx, epoch.Add(requestTimeout), &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{ActivityID: "second", NodeID: b, Request: msg})
	require.Equal(t, coordt.ActivityID("second"), state.(*StatePoolPublishFinished[tiny.Key, tiny.Node]).ActivityID)
	require.Equal(t, 1, advances.since())

	// once its request deadline has passed, the first publish drops its only node and fails
	state = p.Advance(ctx, epoch.Add(requestTimeout+time.Nanosecond), &EventPoolPoll{})
	st, ok := state.(*StatePoolPublishFailure)
	require.True(t, ok, "state is %T", state)
	require.Equal(t, coordt.ActivityID("first"), st.ActivityID)
	require.ErrorIs(t, st.Error, ErrQuorumNotReached)
}

// TestPoolStoppingHeldPublishKeepsSlotsTaken checks that stopping a publish that was held, and so
// never started, does not free a slot that a running publish holds.
func TestPoolStoppingHeldPublishKeepsSlotsTaken(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	msg := tiny.Message{Content: "store this"}
	start := func(id coordt.ActivityID, n tiny.Node) PoolState {
		return p.Advance(ctx, epoch, &EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{ActivityID: id, Message: msg, Nodes: []tiny.Node{n}, Quorum: 1})
	}

	state := start("running", tiny.NewNode(0b00000100))
	require.IsType(t, &StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = start("held", tiny.NewNode(0b00000101))
	require.IsType(t, &StatePoolWaiting{}, state)

	state = p.Advance(ctx, epoch, &EventPoolStopPublish{ActivityID: "held"})
	require.Equal(t, coordt.ActivityID("held"), state.(*StatePoolPublishFailure).ActivityID)

	// the running publish still holds the only slot, so a new publish is held too
	state = start("later", tiny.NewNode(0b00000110))
	require.IsType(t, &StatePoolWaiting{}, state)
}

// TestPoolMatchesPollingEveryPublish drives two pools of static publishes in lockstep through the
// same random sequence of store outcomes, lost requests, clock steps and stops. The reference pool
// has every publish marked as not waiting before each advance, so it polls every publish as the
// pool did before waiting publishes were skipped. Every state the two return must be equal.
func TestPoolMatchesPollingEveryPublish(t *testing.T) {
	errNoSpace := errors.New("no space")

	for seed := range uint64(50) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(seed, 7))
			pubs := 1 + rng.IntN(20)
			cfg := DefaultPoolConfig()
			cfg.Concurrency = 1 + rng.IntN(pubs)

			fast, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
			require.NoError(t, err)
			ref, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
			require.NoError(t, err)

			now := epoch
			advance := func(ev PoolEvent) PoolState {
				for _, e := range ref.pubs {
					e.waiting = false
				}
				want := ref.Advance(ctx, now, ev)
				got := fast.Advance(ctx, now, ev)
				require.Equal(t, want, got)
				return got
			}

			var pending []*StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]
			ended := 0
			handle := func(st PoolState) bool {
				switch st := st.(type) {
				case *StatePoolStoreRecord[tiny.Key, tiny.Node, tiny.Message]:
					pending = append(pending, st)
				case *StatePoolPublishFinished[tiny.Key, tiny.Node], *StatePoolPublishFailure:
					ended++
				default:
					return false
				}
				return true
			}

			ids := make([]coordt.ActivityID, pubs)
			for i := range ids {
				ids[i] = coordt.ActivityID(fmt.Sprintf("p%d", i))
				nodes := make([]tiny.Node, 1+rng.IntN(6))
				for j := range nodes {
					nodes[j] = tiny.NewNode(tiny.Key(1 + rng.IntN(255)))
				}
				handle(advance(&EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID: ids[i],
					Message:    tiny.Message{Content: string(ids[i])},
					Nodes:      nodes,
					Quorum:     1 + rng.IntN(len(nodes)),
				}))
			}

			var ev PoolEvent = &EventPoolPoll{}
			for step := 0; ended < pubs; step++ {
				require.Less(t, step, 100000, "publishes did not end")
				if handle(advance(ev)) {
					ev = &EventPoolPoll{}
					continue
				}
				ev = &EventPoolPoll{}
				switch r := rng.IntN(20); {
				case r == 0:
					ev = &EventPoolStopPublish{ActivityID: ids[rng.IntN(pubs)]}
				case r < 5 || len(pending) == 0:
					now = now.Add(time.Duration(rng.IntN(30)) * time.Second)
				default:
					i := rng.IntN(len(pending))
					req := pending[i]
					pending = slices.Delete(pending, i, i+1)
					switch rng.IntN(4) {
					case 0:
						ev = &EventPoolStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{ActivityID: req.ActivityID, NodeID: req.NodeID, Request: req.Message, Error: errNoSpace}
					case 1:
						// the request is lost and its node never replies
					default:
						ev = &EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{ActivityID: req.ActivityID, NodeID: req.NodeID, Request: req.Message}
					}
				}
			}
		})
	}
}

func TestPoolEventInterfaceConformance(t *testing.T) {
	events := []PoolEvent{
		&EventPoolStopPublish{},
		&EventPoolPoll{},
		&EventPoolStartFollowUp[tiny.Key, tiny.Node, tiny.Message]{},
		&EventPoolStartStatic[tiny.Key, tiny.Node, tiny.Message]{},
		&EventPoolStartOptimistic[tiny.Key, tiny.Node, tiny.Message]{},
		&EventPoolGetCloserNodesSuccess[tiny.Key, tiny.Node]{},
		&EventPoolGetCloserNodesFailure[tiny.Key, tiny.Node]{},
		&EventPoolStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{},
		&EventPoolStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{},
	}
	for _, ev := range events {
		ev.poolEvent() // drives test coverage
	}
}

// epoch is the base instant for tests. State machines take the current time as a
// parameter, so tests move time by passing a later instant rather than by advancing a clock.
var epoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
