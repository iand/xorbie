package publish

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

// testActivityID is the id the publish state machines under test report progress under.
const testActivityID = coordt.ActivityID("test")

// newStaticTest creates a Static state machine for the query id "test" that stores with nodes and
// succeeds once quorum of them store the record.
func newStaticTest(t *testing.T, quorum int, nodes ...tiny.Node) *Static[tiny.Key, tiny.Node, tiny.Message] {
	t.Helper()
	return newStaticTestCfg(t, DefaultStaticConfig(), quorum, nodes...)
}

// newStaticTestCfg creates a Static state machine configured with cfg that stores with nodes and
// succeeds once quorum of them store the record.
func newStaticTestCfg(t *testing.T, cfg *StaticConfig, quorum int, nodes ...tiny.Node) *Static[tiny.Key, tiny.Node, tiny.Message] {
	t.Helper()

	msg := tiny.Message{Content: "store this"}
	s, err := NewStatic(testActivityID, msg, nodes, quorum, cfg)
	require.NoError(t, err)
	return s
}

// TestStaticContactsEverySeedOnce checks that a static publish asks for its record to be
// stored with each of the nodes it was seeded with, one node per advance.
func TestStaticContactsEverySeedOnce(t *testing.T) {
	ctx := context.Background()
	now := epoch

	seeds := []tiny.Node{tiny.NewNode(4), tiny.NewNode(5), tiny.NewNode(6)}

	contacted := make(map[string]bool, len(seeds))

	sm := newStaticTest(t, len(seeds), seeds...)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	for range seeds {
		st, ok := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message])
		require.True(t, ok, "state is %T", state)
		require.Equal(t, testActivityID, st.ActivityID)
		require.Equal(t, "store this", st.Message.Content)
		require.False(t, contacted[st.NodeID.String()], "node contacted twice")
		contacted[st.NodeID.String()] = true

		state = sm.Advance(ctx, now, &EventPublishPoll{})
	}

	require.Len(t, contacted, len(seeds))

	// with every seed contacted and none having replied the publish is waiting
	require.IsType(t, &StatePublishWaiting{}, state)
}

// TestStaticContactsNodesInOrderOnce checks that a static publish contacts its nodes in the order
// given and contacts a node listed twice only once.
func TestStaticContactsNodesInOrderOnce(t *testing.T) {
	ctx := context.Background()
	a, b, c := tiny.NewNode(6), tiny.NewNode(4), tiny.NewNode(5)

	sm := newStaticTest(t, 3, a, b, a, c)

	var contacted []tiny.Node
	state := sm.Advance(ctx, epoch, &EventPublishStart[tiny.Key, tiny.Node]{})
	for {
		st, ok := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message])
		if !ok {
			break
		}
		contacted = append(contacted, st.NodeID)
		state = sm.Advance(ctx, epoch, &EventPublishPoll{})
	}
	require.IsType(t, &StatePublishWaiting{}, state)
	require.Equal(t, []tiny.Node{a, b, c}, contacted)
}

// TestStaticStoreOutcomes checks how a static publish counts the outcome of a store, including
// outcomes for nodes outside its set and outcomes that arrive after a request timed out.
func TestStaticStoreOutcomes(t *testing.T) {
	a, b := tiny.NewNode(4), tiny.NewNode(5)
	stranger := tiny.NewNode(9)
	errNoSpace := fmt.Errorf("no space")
	requestTimeout := DefaultStaticConfig().RequestTimeout
	late := epoch.Add(requestTimeout).Add(1)

	type outcome struct {
		at      time.Time
		node    tiny.Node
		success bool
	}

	testCases := []struct {
		name      string
		quorum    int
		outcomes  []outcome
		want      string // the type of state after the last outcome
		contacted []tiny.Node
		errNodes  []tiny.Node
	}{
		{
			name:      "success from node outside the set is ignored",
			quorum:    1,
			outcomes:  []outcome{{at: epoch, node: stranger, success: true}},
			want:      "waiting",
			contacted: nil,
		},
		{
			name:      "failure from node outside the set is ignored",
			quorum:    2,
			outcomes:  []outcome{{at: epoch, node: stranger}, {at: epoch, node: a, success: true}, {at: epoch, node: b, success: true}},
			want:      "finished",
			contacted: []tiny.Node{a, b},
		},
		{
			name:     "repeated success counts once",
			quorum:   2,
			outcomes: []outcome{{at: epoch, node: a, success: true}, {at: epoch, node: a, success: true}},
			want:     "waiting",
		},
		{
			name:      "failure after success is ignored",
			quorum:    2,
			outcomes:  []outcome{{at: epoch, node: a, success: true}, {at: epoch, node: a}, {at: epoch, node: b, success: true}},
			want:      "finished",
			contacted: []tiny.Node{a, b},
		},
		{
			name:      "success after its request deadline counts while the other node times out",
			quorum:    1,
			outcomes:  []outcome{{at: late, node: a, success: true}},
			want:      "finished",
			contacted: []tiny.Node{a, b},
			errNodes:  []tiny.Node{b},
		},
		{
			name:      "failure reports its error",
			quorum:    1,
			outcomes:  []outcome{{at: epoch, node: a}, {at: epoch, node: b, success: true}},
			want:      "finished",
			contacted: []tiny.Node{a, b},
			errNodes:  []tiny.Node{a},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sm := newStaticTest(t, tc.quorum, a, b)

			state := sm.Advance(ctx, epoch, &EventPublishStart[tiny.Key, tiny.Node]{})
			require.Equal(t, a, state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID)
			state = sm.Advance(ctx, epoch, &EventPublishPoll{})
			require.Equal(t, b, state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID)

			for _, o := range tc.outcomes {
				if o.success {
					state = sm.Advance(ctx, o.at, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: o.node})
				} else {
					state = sm.Advance(ctx, o.at, &EventPublishStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{NodeID: o.node, Error: errNoSpace})
				}
			}

			switch tc.want {
			case "waiting":
				require.IsType(t, &StatePublishWaiting{}, state)
			case "finished":
				st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
				require.True(t, ok, "state is %T", state)
				require.Equal(t, tc.contacted, st.Contacted)
				require.Len(t, st.Errors, len(tc.errNodes))
				for _, n := range tc.errNodes {
					require.Equal(t, n, st.Errors[n.String()].Node)
				}
			}
		})
	}
}

// TestStaticStoreRecordCarriesDeadline checks that the store record state reports the deadline the
// request should complete by.
func TestStaticStoreRecordCarriesDeadline(t *testing.T) {
	ctx := context.Background()
	now := epoch

	cfg := DefaultStaticConfig()

	sm := newStaticTestCfg(t, cfg, 1, tiny.NewNode(4))

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	st, ok := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, now.Add(cfg.RequestTimeout), st.Deadline)
}

// TestStaticWaitingReportsEarliestDeadline checks that a static publish waiting on a store
// record request reports that request's deadline as the time it should next be advanced.
func TestStaticWaitingReportsEarliestDeadline(t *testing.T) {
	ctx := context.Background()
	now := epoch

	cfg := DefaultStaticConfig()

	sm := newStaticTestCfg(t, cfg, 1, tiny.NewNode(4))

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = sm.Advance(ctx, now, &EventPublishPoll{})
	require.IsType(t, &StatePublishWaiting{}, state)
	require.Equal(t, now.Add(cfg.RequestTimeout), state.(*StatePublishWaiting).NextDue)
}

// TestStaticFinishesWhenEveryStoreSucceeds checks that a static publish whose quorum is every
// node finishes, reporting no errors, once all of them have stored the record.
func TestStaticFinishesWhenEveryStoreSucceeds(t *testing.T) {
	ctx := context.Background()
	now := epoch

	a := tiny.NewNode(4)
	b := tiny.NewNode(5)

	sm := newStaticTest(t, 2, a, b)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)
	state = sm.Advance(ctx, now, &EventPublishPoll{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// the first node stores the record, leaving the second outstanding
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: a,
	})
	require.IsType(t, &StatePublishWaiting{}, state)

	// the second stores the record too, which meets the quorum
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: b,
	})

	st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Equal(t, testActivityID, st.ActivityID)
	require.ElementsMatch(t, []tiny.Node{a, b}, st.Contacted)
	require.Empty(t, st.Errors)
}

// TestStaticFinishesAtQuorumBeforeContactingAll checks that a static publish finishes as soon as
// the quorum has stored the record, leaving any node it has not yet reached uncontacted.
func TestStaticFinishesAtQuorumBeforeContactingAll(t *testing.T) {
	ctx := context.Background()
	now := epoch

	seeds := []tiny.Node{tiny.NewNode(4), tiny.NewNode(5), tiny.NewNode(6)}

	sm := newStaticTest(t, 2, seeds...)

	// contact the first node, then let it store the record
	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	first := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID

	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: first})
	second := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID

	// the second store meets the quorum of two, so the third node is never contacted
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: second})

	st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.ElementsMatch(t, []tiny.Node{first, second}, st.Contacted)
	require.Empty(t, st.Errors)
}

// TestStaticSurvivesFailureWhenQuorumReachable checks that a static publish drops a node that
// fails to store the record, carries on, and finishes once the quorum is met, reporting the
// failed node in its errors.
func TestStaticSurvivesFailureWhenQuorumReachable(t *testing.T) {
	ctx := context.Background()
	now := epoch

	seeds := []tiny.Node{tiny.NewNode(4), tiny.NewNode(5), tiny.NewNode(6)}

	sm := newStaticTest(t, 2, seeds...)

	// contact all three nodes
	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	n1 := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID
	state = sm.Advance(ctx, now, &EventPublishPoll{})
	n2 := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID
	state = sm.Advance(ctx, now, &EventPublishPoll{})
	n3 := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID

	// the first node fails, which does not end the operation
	storeErr := fmt.Errorf("no space")
	state = sm.Advance(ctx, now, &EventPublishStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: n1,
		Error:  storeErr,
	})
	require.IsType(t, &StatePublishWaiting{}, state)

	// the other two store the record, meeting the quorum
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: n2})
	require.IsType(t, &StatePublishWaiting{}, state)
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: n3})

	st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.ElementsMatch(t, []tiny.Node{n1, n2, n3}, st.Contacted)
	require.Len(t, st.Errors, 1)
	require.ErrorIs(t, st.Errors[n1.String()].Err, storeErr)
}

// TestStaticFailsWhenQuorumUnreachable checks that a static publish that runs out of nodes to try
// before the quorum is met fails, wrapping [ErrQuorumNotReached].
func TestStaticFailsWhenQuorumUnreachable(t *testing.T) {
	ctx := context.Background()
	now := epoch

	a := tiny.NewNode(4)
	b := tiny.NewNode(5)

	sm := newStaticTest(t, 2, a, b)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	first := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID
	state = sm.Advance(ctx, now, &EventPublishPoll{})
	second := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID

	// one node fails and the other stores the record, leaving one success against a quorum of two
	state = sm.Advance(ctx, now, &EventPublishStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: first,
		Error:  fmt.Errorf("no space"),
	})
	require.IsType(t, &StatePublishWaiting{}, state)
	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{NodeID: second})

	st, ok := state.(*StatePublishFailure)
	require.True(t, ok, "state is %T", state)
	require.Equal(t, testActivityID, st.ActivityID)
	require.ErrorIs(t, st.Error, ErrQuorumNotReached)
}

// TestStaticRequestTimeoutDropsNode checks that a static publish drops a node whose store request
// passes its deadline, carries on, and finishes once another node meets the quorum, reporting the
// timed-out node's error as [ErrTimeout].
func TestStaticRequestTimeoutDropsNode(t *testing.T) {
	ctx := context.Background()
	now := epoch

	cfg := DefaultStaticConfig()

	sm := newStaticTestCfg(t, cfg, 1, tiny.NewNode(4), tiny.NewNode(5))

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	first := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID
	state = sm.Advance(ctx, now, &EventPublishPoll{})
	second := state.(*StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]).NodeID

	// past the request deadline the second node stores the record, so the first is dropped as
	// timed out and the quorum of one is met
	state = sm.Advance(ctx, now.Add(cfg.RequestTimeout).Add(1), &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: second,
	})

	st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.ElementsMatch(t, []tiny.Node{first, second}, st.Contacted)
	require.ErrorIs(t, st.Errors[first.String()].Err, ErrTimeout)
}

// TestStaticFailsWhenLastNodeRequestTimesOut checks that a static publish whose only outstanding
// request passes its deadline runs out of nodes and fails, wrapping [ErrQuorumNotReached].
func TestStaticFailsWhenLastNodeRequestTimesOut(t *testing.T) {
	ctx := context.Background()
	now := epoch

	cfg := DefaultStaticConfig()

	sm := newStaticTestCfg(t, cfg, 1, tiny.NewNode(4))

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = sm.Advance(ctx, now.Add(cfg.RequestTimeout).Add(1), &EventPublishPoll{})

	st, ok := state.(*StatePublishFailure)
	require.True(t, ok, "state is %T", state)
	require.ErrorIs(t, st.Error, ErrQuorumNotReached)
}

// TestStaticFailsWhenOperationTimesOut checks that a static publish fails, wrapping [ErrTimeout],
// once the whole operation passes its deadline, ahead of reaping the request that shares it.
func TestStaticFailsWhenOperationTimesOut(t *testing.T) {
	ctx := context.Background()
	now := epoch

	cfg := DefaultStaticConfig()
	cfg.RequestTimeout = 10 * time.Minute
	cfg.Timeout = time.Minute

	sm := newStaticTestCfg(t, cfg, 1, tiny.NewNode(4))

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = sm.Advance(ctx, now.Add(cfg.Timeout).Add(1), &EventPublishPoll{})

	st, ok := state.(*StatePublishFailure)
	require.True(t, ok, "state is %T", state)
	require.ErrorIs(t, st.Error, ErrTimeout)
}

// TestStaticInvalidQuorum checks that a static publish rejects a quorum that is not between one
// and the number of nodes.
func TestStaticInvalidQuorum(t *testing.T) {
	msg := tiny.Message{Content: "store this"}
	nodes := []tiny.Node{tiny.NewNode(4), tiny.NewNode(5)}

	testCases := []struct {
		name   string
		nodes  []tiny.Node
		quorum int
		valid  bool
	}{
		{name: "zero", nodes: nodes, quorum: 0, valid: false},
		{name: "negative", nodes: nodes, quorum: -1, valid: false},
		{name: "exceeds", nodes: nodes, quorum: 3, valid: false},
		{name: "empty_nodes", nodes: nil, quorum: 1, valid: false},
		{name: "one", nodes: nodes, quorum: 1, valid: true},
		{name: "all", nodes: nodes, quorum: 2, valid: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewStatic(testActivityID, msg, tc.nodes, tc.quorum, DefaultStaticConfig())
			if tc.valid {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}
}

// TestStaticStopFails checks that stopping a static publish fails the whole operation.
func TestStaticStopFails(t *testing.T) {
	ctx := context.Background()
	now := epoch

	a := tiny.NewNode(4)
	b := tiny.NewNode(5)

	sm := newStaticTest(t, 2, a, b)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = sm.Advance(ctx, now, &EventPublishStop{})

	st, ok := state.(*StatePublishFailure)
	require.True(t, ok, "state is %T", state)
	require.Equal(t, testActivityID, st.ActivityID)
	require.ErrorIs(t, st.Error, ErrPublishStopped)
}

// TestStaticFailedIsSticky checks that a static publish polled after it has failed reports the
// same failure rather than reporting any other state.
func TestStaticFailedIsSticky(t *testing.T) {
	ctx := context.Background()
	now := epoch

	a := tiny.NewNode(4)

	sm := newStaticTest(t, 1, a)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// the only node fails, so the quorum can no longer be met
	state = sm.Advance(ctx, now, &EventPublishStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: a,
		Error:  fmt.Errorf("no space"),
	})
	require.IsType(t, &StatePublishFailure{}, state)

	state = sm.Advance(ctx, now, &EventPublishPoll{})
	st, ok := state.(*StatePublishFailure)
	require.True(t, ok, "state is %T", state)
	require.ErrorIs(t, st.Error, ErrQuorumNotReached)
}

// TestStaticFinishedIsSticky checks that a static publish polled after it has finished
// reports the same result rather than reporting that it is idle.
func TestStaticFinishedIsSticky(t *testing.T) {
	ctx := context.Background()
	now := epoch

	a := tiny.NewNode(4)

	sm := newStaticTest(t, 1, a)

	state := sm.Advance(ctx, now, &EventPublishStart[tiny.Key, tiny.Node]{})
	require.IsType(t, &StatePublishStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, state)

	state = sm.Advance(ctx, now, &EventPublishStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		NodeID: a,
	})
	require.IsType(t, &StatePublishFinished[tiny.Key, tiny.Node]{}, state)

	state = sm.Advance(ctx, now, &EventPublishPoll{})
	st, ok := state.(*StatePublishFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.ElementsMatch(t, []tiny.Node{a}, st.Contacted)
}
