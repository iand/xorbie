package publish

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

var _ coordt.StateMachine[RegionEvent, RegionState] = (*Region[tiny.Key, tiny.Node, tiny.Message])(nil)

// testRegionID is the id a region publish under test derives its child ids from.
const testRegionID = coordt.ActivityID("region")

// regionRecord is the record source used by the region publish tests, tagging each message with its
// key so a driver can tell which key a store belongs to.
func regionRecord(k tiny.Key) tiny.Message {
	return tiny.Message{Content: "region", TargetKey: k}
}

// newRegionTest creates a RegionPublish for the region id "region" over keys, storing each with its
// r closest nodes and running at most maxInFlight per-key publishes at once.
func newRegionTest(t *testing.T, keys []tiny.Key, nodes []tiny.Node, r, maxInFlight int) *Region[tiny.Key, tiny.Node, tiny.Message] {
	t.Helper()
	self := tiny.NewNode(0)
	cfg := DefaultRegionPublishConfig()
	cfg.Replication = r
	cfg.MaxInFlight = maxInFlight
	rp, err := NewRegionPublish(testRegionID, self, keys, nodes, regionRecord, cfg)
	require.NoError(t, err)
	return rp
}

// drive runs the region to completion, replying success to every store record it surfaces. It
// returns the nodes each key was stored with and the finished state.
func drive(t *testing.T, rp *Region[tiny.Key, tiny.Node, tiny.Message]) (map[tiny.Key][]tiny.Node, *StateRegionFinished[tiny.Key, tiny.Node]) {
	t.Helper()
	ctx := context.Background()
	now := epoch

	perKey := map[tiny.Key][]tiny.Node{}
	ev := RegionEvent(&EventRegionPoll{})
	for range 1000 {
		switch st := rp.Advance(ctx, now, ev).(type) {
		case *StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message]:
			perKey[st.Message.TargetKey] = append(perKey[st.Message.TargetKey], st.NodeID)
			ev = &EventRegionStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
				ActivityID: st.ActivityID,
				NodeID:     st.NodeID,
				Request:    st.Message,
				Response:   st.Message,
			}
		case *StateRegionWaiting:
			ev = &EventRegionPoll{}
		case *StateRegionFinished[tiny.Key, tiny.Node]:
			return perKey, st
		}
	}
	t.Fatal("region did not finish")
	return nil, nil
}

// TestRegionPublishesEveryKeyWithClosestNodes checks that a region stores every key with its r
// closest nodes in the region, uses each node at most once per key, and reports each key finished.
func TestRegionPublishesEveryKeyWithClosestNodes(t *testing.T) {
	keys := []tiny.Key{0b0000_0001, 0b0100_0000, 0b1000_0001}
	nodes := []tiny.Node{tiny.NewNode(0b0000_0010), tiny.NewNode(0b0100_0001), tiny.NewNode(0b1000_0000), tiny.NewNode(0b1100_0000)}

	rp := newRegionTest(t, keys, nodes, 2, len(keys))

	perKey, fin := drive(t, rp)

	require.Len(t, perKey, len(keys), "every key should be published")
	for _, k := range keys {
		got := perKey[k]
		require.Len(t, got, 2, "each key is stored with r nodes")
		seen := map[string]bool{}
		for _, n := range got {
			require.Contains(t, nodes, n, "a stored node must belong to the region")
			require.False(t, seen[n.String()], "a key must not be stored with the same node twice")
			seen[n.String()] = true
		}
	}

	require.Len(t, fin.Results, len(keys), "every key has a result")
	for _, res := range fin.Results {
		require.Contains(t, keys, res.Key)
		require.Len(t, res.Contacted, 2)
		require.Empty(t, res.Errors, "every store succeeded")
	}
}

// TestRegionCapGatesInFlightPublishes checks that a region starts no more than maxInFlight per-key
// publishes at once and waits rather than starting another key while the cap is full.
func TestRegionCapGatesInFlightPublishes(t *testing.T) {
	ctx := context.Background()
	now := epoch

	keys := []tiny.Key{1, 2, 3}
	nodes := []tiny.Node{tiny.NewNode(8)}

	rp := newRegionTest(t, keys, nodes, 1, 1)

	// the cap of one lets a single key's store go out
	first, ok := rp.Advance(ctx, now, &EventRegionPoll{}).(*StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "expected a store record")

	// with the cap full and its store unanswered, a poll waits rather than starting another key
	state := rp.Advance(ctx, now, &EventRegionPoll{})
	require.IsType(t, &StateRegionWaiting{}, state)
	require.Equal(t, now.Add(DefaultStaticConfig().RequestTimeout), state.(*StateRegionWaiting).NextDue)

	// answering the first store frees the slot, so the next poll starts a different key
	second, ok := rp.Advance(ctx, now, &EventRegionStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: first.ActivityID,
		NodeID:     first.NodeID,
		Request:    first.Message,
	}).(*StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "freeing the slot lets the next key start")
	require.NotEqual(t, first.Message.TargetKey, second.Message.TargetKey, "a different key starts")
}

// TestRegionMintsUniqueChildIDs checks that every key a region publishes is given a distinct child
// id derived from, but not equal to, the region id.
func TestRegionMintsUniqueChildIDs(t *testing.T) {
	keys := []tiny.Key{1, 2, 3}
	nodes := []tiny.Node{tiny.NewNode(4)}

	rp := newRegionTest(t, keys, nodes, 1, len(keys))

	ctx := context.Background()
	now := epoch

	seen := map[coordt.ActivityID]tiny.Key{}
	ev := RegionEvent(&EventRegionPoll{})
	for range 1000 {
		switch st := rp.Advance(ctx, now, ev).(type) {
		case *StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message]:
			require.NotEqual(t, testRegionID, st.ActivityID, "child's activity id must differ from the region's activity id")
			if k, ok := seen[st.ActivityID]; ok {
				require.Equal(t, k, st.Message.TargetKey, "a child id is reused for a different key")
			}
			seen[st.ActivityID] = st.Message.TargetKey
			ev = &EventRegionStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{ActivityID: st.ActivityID, NodeID: st.NodeID, Request: st.Message}
		case *StateRegionWaiting:
			ev = &EventRegionPoll{}
		case *StateRegionFinished[tiny.Key, tiny.Node]:
			require.Len(t, seen, len(keys), "one distinct child id per key")
			return
		}
	}
	t.Fatal("region did not finish")
}

// TestRegionOffersEachKeyItsClosestNodes checks that a region offers each key only the r nodes
// closest to it, so an over-large region never over-stores.
func TestRegionOffersEachKeyItsClosestNodes(t *testing.T) {
	nodes := []tiny.Node{tiny.NewNode(0b0000_0001), tiny.NewNode(0b0000_0010), tiny.NewNode(0b1000_0000), tiny.NewNode(0b1100_0000)}
	key := tiny.Key(0b0000_0011)

	rp := newRegionTest(t, []tiny.Key{key}, nodes, 2, 1)

	perKey, _ := drive(t, rp)

	want := []tiny.Node{tiny.NewNode(0b0000_0001), tiny.NewNode(0b0000_0010)}
	require.ElementsMatch(t, want, perKey[key])
}

// TestRegionStoreRecordCarriesDeadline checks that the store record state reports the deadline the
// request should complete by, carried up from the per-key publish.
func TestRegionStoreRecordCarriesDeadline(t *testing.T) {
	ctx := context.Background()
	now := epoch

	rp := newRegionTest(t, []tiny.Key{1}, []tiny.Node{tiny.NewNode(8)}, 1, 1)

	st, ok := rp.Advance(ctx, now, &EventRegionPoll{}).(*StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "state is %T", st)
	require.Equal(t, now.Add(DefaultStaticConfig().RequestTimeout), st.Deadline)
}

// TestRegionSmallerThanReplicationOffersEveryNode checks that a region holding fewer nodes than the
// replication factor stores a key with every node it has.
func TestRegionSmallerThanReplicationOffersEveryNode(t *testing.T) {
	nodes := []tiny.Node{tiny.NewNode(4), tiny.NewNode(5)}

	rp := newRegionTest(t, []tiny.Key{1}, nodes, 20, 1)

	perKey, _ := drive(t, rp)
	require.ElementsMatch(t, nodes, perKey[1])
}

// TestRegionWithNoKeysFinishesImmediately checks that a region holding no keys has nothing to
// publish and finishes on its first advance.
func TestRegionWithNoKeysFinishesImmediately(t *testing.T) {
	rp := newRegionTest(t, nil, []tiny.Node{tiny.NewNode(4)}, 2, 4)

	state := rp.Advance(context.Background(), epoch, &EventRegionPoll{})
	fin, ok := state.(*StateRegionFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Empty(t, fin.Results)
}

// TestRegionNotFinishedWhileChildOutstanding checks that a region with every key started keeps
// waiting until the last store is answered.
func TestRegionNotFinishedWhileChildOutstanding(t *testing.T) {
	ctx := context.Background()
	now := epoch

	rp := newRegionTest(t, []tiny.Key{1}, []tiny.Node{tiny.NewNode(8)}, 1, 1)

	only, ok := rp.Advance(ctx, now, &EventRegionPoll{}).(*StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "expected a store record")

	// the only key has started but its store is unanswered, so the region waits
	require.IsType(t, &StateRegionWaiting{}, rp.Advance(ctx, now, &EventRegionPoll{}))

	// answering the store finishes the region
	require.IsType(t, &StateRegionFinished[tiny.Key, tiny.Node]{}, rp.Advance(ctx, now, &EventRegionStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: only.ActivityID,
		NodeID:     only.NodeID,
		Request:    only.Message,
	}))
}

// TestRegionRecordsPerKeyFailure checks that a store failure leaves that key's publish unable to
// meet its quorum, which is reported against the key as [ErrQuorumNotReached] in the finished state.
func TestRegionRecordsPerKeyFailure(t *testing.T) {
	ctx := context.Background()
	now := epoch

	node := tiny.NewNode(8)
	rp := newRegionTest(t, []tiny.Key{1}, []tiny.Node{node}, 1, 1)

	only, ok := rp.Advance(ctx, now, &EventRegionPoll{}).(*StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message])
	require.True(t, ok, "expected a store record")

	failure := errors.New("store refused")
	state := rp.Advance(ctx, now, &EventRegionStoreRecordFailure[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: only.ActivityID,
		NodeID:     only.NodeID,
		Request:    only.Message,
		Error:      failure,
	})

	fin, ok := state.(*StateRegionFinished[tiny.Key, tiny.Node])
	require.True(t, ok, "state is %T", state)
	require.Len(t, fin.Results, 1)
	require.Equal(t, tiny.Key(1), fin.Results[0].Key)
	require.ErrorIs(t, fin.Results[0].Err, ErrQuorumNotReached)
}

// TestRegionIgnoresUnknownChildOutcome checks that an outcome naming a child the region never
// started leaves its accounting untouched.
func TestRegionIgnoresUnknownChildOutcome(t *testing.T) {
	ctx := context.Background()
	now := epoch

	rp := newRegionTest(t, []tiny.Key{1, 2}, []tiny.Node{tiny.NewNode(8)}, 1, 1)

	require.IsType(t, &StateRegionStoreRecord[tiny.Key, tiny.Node, tiny.Message]{}, rp.Advance(ctx, now, &EventRegionPoll{}))

	// an outcome for an id the region never handed out must not free the occupied slot
	state := rp.Advance(ctx, now, &EventRegionStoreRecordSuccess[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: coordt.ActivityID("bogus"),
		NodeID:     tiny.NewNode(8),
	})
	require.IsType(t, &StateRegionWaiting{}, state)
}
