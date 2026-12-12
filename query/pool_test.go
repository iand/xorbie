package query

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/kadtest"
	"github.com/ipfs/go-libdht/kad/key"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

func TestPoolConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		require.NoError(t, cfg.Validate())
	})

	t.Run("concurrency positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Concurrency = 0
		require.Error(t, cfg.Validate())
		cfg.Concurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("timeout positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Timeout = 0
		require.Error(t, cfg.Validate())
		cfg.Timeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("replication positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.Replication = 0
		require.Error(t, cfg.Validate())
		cfg.Replication = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("query concurrency positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.QueryConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.QueryConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("request timeout positive", func(t *testing.T) {
		cfg := DefaultPoolConfig()
		cfg.RequestTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.RequestTimeout = -1
		require.Error(t, cfg.Validate())
	})
}

func TestPoolStartsIdle(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	state := p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)
}

func TestPoolStopWhenNoQueries(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	state := p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)
}

func TestPoolAddFindCloserQueryStartsIfCapacity(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	activityID := coordt.ActivityID("test")

	// first thing the new pool should do is start the query
	state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		Target:     target,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// the query should attempt to contact the node it was given
	st := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])

	// the query should be the one just added
	require.Equal(t, activityID, st.ActivityID)

	// the query should attempt to contact the node it was given
	require.Equal(t, a, st.NodeID)

	// with the correct target
	require.True(t, key.Equal(target, st.Target))

	// now the pool reports that it is waiting
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
}

func TestPoolAddQueryStartsIfCapacity(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	activityID := coordt.ActivityID("test")
	msg := tiny.Message{Content: "msg"}
	// first thing the new pool should do is start the query
	state := p.Advance(ctx, now, &EventPoolAddQuery[tiny.Key, tiny.Node, tiny.Message]{
		ActivityID: activityID,
		Target:     target,
		Message:    msg,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolSendMessage[tiny.Key, tiny.Node, tiny.Message]{}, state)

	// the query should attempt to contact the node it was given
	st := state.(*StatePoolSendMessage[tiny.Key, tiny.Node, tiny.Message])

	// the query should be the one just added
	require.Equal(t, activityID, st.ActivityID)

	// the query should attempt to contact the node it was given
	require.Equal(t, a, st.NodeID)

	// with the correct message
	require.Equal(t, msg, st.Message)

	// now the pool reports that it is waiting
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
}

func TestPoolNodeResponse(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	activityID := coordt.ActivityID("test")

	// first thing the new pool should do is start the query
	state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		Target:     target,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// the query should attempt to contact the node it was given
	st := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID, st.ActivityID)
	require.Equal(t, a, st.NodeID)

	// notify query that node was contacted successfully, but no closer nodes
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		NodeID:     a,
	})

	// pool should respond that query has finished
	require.IsType(t, &StatePoolQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StatePoolQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, activityID, stf.ActivityID)
	require.Equal(t, 1, stf.Stats.Requests)
	require.Equal(t, 1, stf.Stats.Success)
	require.False(t, stf.Cancelled)
}

// TestPoolStopQueryReportsCancelled checks that a query stopped through the pool finishes with
// Cancelled set and carries the nodes that had answered before it was stopped.
func TestPoolStopQueryReportsCancelled(t *testing.T) {
	ctx := context.Background()
	now := epoch

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, DefaultPoolConfig())
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8

	activityID := coordt.ActivityID("test")

	// the query contacts a first, as the closer of its two seeds
	state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		Target:     target,
		Seed:       []tiny.Node{a, b},
		NumResults: 2,
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	require.Equal(t, a, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)

	// a answers, so the query still needs b before it has converged
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: activityID,
		NodeID:     a,
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// stopping the query reports a cancelled finish with the partial result
	state = p.Advance(ctx, now, &EventPoolStopQuery{ActivityID: activityID})
	require.IsType(t, &StatePoolQueryFinished[tiny.Key, tiny.Node]{}, state)

	stf := state.(*StatePoolQueryFinished[tiny.Key, tiny.Node])
	require.True(t, stf.Cancelled)
	require.Equal(t, []tiny.Node{a}, stf.ClosestNodes)
}

func TestPoolPrefersRunningQueriesOverNewOnes(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2 // allow two queries to run concurrently

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00001000) // 8
	c := tiny.NewNode(0b00010000) // 16
	d := tiny.NewNode(0b00100000) // 32

	// Add the first query
	activityID1 := coordt.ActivityID("1")
	state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID1,
		Target:     target,
		Seed:       []tiny.Node{a, b, c, d},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// the first query should attempt to contact the node it was given
	st := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, st.ActivityID)
	require.Equal(t, a, st.NodeID)

	// Add the second query
	activityID2 := coordt.ActivityID("2")
	state = p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID2,
		Target:     target,
		Seed:       []tiny.Node{a, b, c, d},
	})

	// the first query should continue its operation in preference to starting the new query
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, st.ActivityID)
	require.Equal(t, b, st.NodeID)

	// advance the pool again, the first query should continue its operation in preference to starting the new query
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, st.ActivityID)
	require.Equal(t, c, st.NodeID)

	// advance the pool again, the first query is at capacity so the second query can start
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID2, st.ActivityID)
	require.Equal(t, a, st.NodeID)

	// notify first query that node was contacted successfully, but no closer nodes
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: activityID1,
		NodeID:     a,
	})

	// first query starts a new message request
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, st.ActivityID)
	require.Equal(t, d, st.NodeID)

	// notify first query that next node was contacted successfully, but no closer nodes
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: activityID1,
		NodeID:     b,
	})

	// first query is out of nodes to try so second query can proceed
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID2, st.ActivityID)
	require.Equal(t, b, st.NodeID)
}

func TestPoolRespectsConcurrency(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2      // allow two queries to run concurrently
	cfg.QueryConcurrency = 1 // allow each query to have a single request in flight

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	// Add the first query
	activityID1 := coordt.ActivityID("1")
	state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID1,
		Target:     target,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// the first query should attempt to contact the node it was given
	st := state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, st.ActivityID)
	require.Equal(t, a, st.NodeID)

	// Add the second query
	activityID2 := coordt.ActivityID("2")
	state = p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID2,
		Target:     target,
		Seed:       []tiny.Node{a},
	})

	// the second query should start since the first query has a request in flight
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID2, st.ActivityID)
	require.Equal(t, a, st.NodeID)

	// Add a third query
	activityID3 := coordt.ActivityID("3")
	state = p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: activityID3,
		Target:     target,
		Seed:       []tiny.Node{a},
	})

	// the third query should wait since the pool has reached maximum concurrency
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)

	// notify first query that next node was contacted successfully, but no closer nodes
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: activityID1,
		NodeID:     a,
	})

	// first query is out of nodes so it has finished
	require.IsType(t, &StatePoolQueryFinished[tiny.Key, tiny.Node]{}, state)
	stf := state.(*StatePoolQueryFinished[tiny.Key, tiny.Node])
	require.Equal(t, activityID1, stf.ActivityID)

	// advancing pool again allows query 3 to start
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
	st = state.(*StatePoolFindCloser[tiny.Key, tiny.Node])
	require.Equal(t, activityID3, st.ActivityID)
	require.Equal(t, a, st.NodeID)
}

func TestPoolQueryTimeout(t *testing.T) {
	testCases := []struct {
		name             string
		queryConcurrency int
	}{
		{name: "waiting with capacity", queryConcurrency: 3},
		{name: "waiting at capacity", queryConcurrency: 1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			now := epoch
			cfg := DefaultPoolConfig()
			cfg.Timeout = 3 * time.Minute
			cfg.QueryConcurrency = tc.queryConcurrency

			// the request must outlive the query so the query is still waiting for a
			// response when its own deadline passes
			cfg.RequestTimeout = time.Hour

			self := tiny.NewNode(0)
			p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
			require.NoError(t, err)

			target := tiny.Key(0b00000001)
			a := tiny.NewNode(0b00000100) // 4

			activityID := coordt.ActivityID("test")

			state := p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
				ActivityID: activityID,
				Target:     target,
				Seed:       []tiny.Node{a},
			})
			require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

			// the node never responds, but the query has not run out of time yet
			now = now.Add(cfg.Timeout - time.Second)
			state = p.Advance(ctx, now, &EventPoolPoll{})
			require.IsType(t, &StatePoolWaitingWithCapacity{}, state)

			// once the deadline passes the pool gives up on the query
			now = now.Add(2 * time.Second)
			state = p.Advance(ctx, now, &EventPoolPoll{})
			require.IsType(t, &StatePoolQueryTimeout{}, state)
			stt := state.(*StatePoolQueryTimeout)
			require.Equal(t, activityID, stt.ActivityID)

			// the timed out query is no longer held by the pool
			state = p.Advance(ctx, now, &EventPoolPoll{})
			require.IsType(t, &StatePoolIdle{}, state)
		})
	}
}

// TestPoolReportsNextDue checks that the query pool reports the earliest instant at which
// advancing it could make progress, taken across the queries it holds.
func TestPoolReportsNextDue(t *testing.T) {
	ctx := context.Background()
	now := epoch
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2
	cfg.QueryConcurrency = 1
	cfg.Timeout = 5 * time.Minute
	cfg.RequestTimeout = time.Minute

	self := tiny.NewNode(0)
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](self, cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00000011) // 3
	c := tiny.NewNode(0b00000101) // 5, closer to the target than a

	// a pool holding no queries has nothing scheduled
	state := p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolIdle{}, state)
	require.True(t, state.(*StatePoolIdle).NextDue.IsZero())

	// the first query dispatches a request whose deadline falls before the query's own
	state = p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: coordt.ActivityID("first"),
		Target:     target,
		Seed:       []tiny.Node{a},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	require.Equal(t, epoch.Add(cfg.RequestTimeout), state.(*StatePoolWaitingWithCapacity).NextDue)

	// a second query started later has a later request deadline, so the pool still
	// reports the first query's
	now = epoch.Add(30 * time.Second)
	state = p.Advance(ctx, now, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID: coordt.ActivityID("second"),
		Target:     target,
		Seed:       []tiny.Node{b},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	require.Equal(t, epoch.Add(cfg.RequestTimeout), state.(*StatePoolWaitingAtCapacity).NextDue)

	// answering the first query's request replaces it with a request to the closer node
	// it learned about, dated from now
	now = epoch.Add(45 * time.Second)
	state = p.Advance(ctx, now, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID:  coordt.ActivityID("first"),
		NodeID:      a,
		CloserNodes: []tiny.Node{c},
	})
	require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)

	// the replacement request expires after the second query's, so the pool now reports
	// the second query's deadline
	state = p.Advance(ctx, now, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	require.Equal(t, epoch.Add(30*time.Second).Add(cfg.RequestTimeout), state.(*StatePoolWaitingAtCapacity).NextDue)
}

// TestPoolPause checks that a paused query does not send new requests until it is resumed, while
// still processing responses, finishing, timing out and stopping as a running query does.
func TestPoolPause(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	c := tiny.NewNode(0b00000010) // 2, closer to the target than a
	activityID := coordt.ActivityID("paused")

	// newPausedPool returns a pool allowing one query with one request in flight, holding a
	// query that has sent its request to a and has then been paused.
	newPausedPool := func(t *testing.T) (*Pool[tiny.Key, tiny.Node, tiny.Message], time.Duration) {
		cfg := DefaultPoolConfig()
		cfg.Concurrency = 1
		cfg.QueryConcurrency = 1
		cfg.Timeout = 3 * time.Minute
		cfg.RequestTimeout = time.Hour

		p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
		require.NoError(t, err)

		state := p.Advance(context.Background(), epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
			ActivityID: activityID,
			Target:     target,
			Seed:       []tiny.Node{a},
		})
		require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
		require.True(t, p.Pause(activityID))
		return p, cfg.Timeout
	}

	ctx := context.Background()

	t.Run("unknown query", func(t *testing.T) {
		p, _ := newPausedPool(t)
		require.False(t, p.Pause("other"))
		require.False(t, p.Resume("other"))
	})

	t.Run("response processed without new request", func(t *testing.T) {
		p, _ := newPausedPool(t)

		// a answers with a closer node, which a running query would contact next
		state := p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
			ActivityID:  activityID,
			NodeID:      a,
			CloserNodes: []tiny.Node{c},
		})
		require.IsType(t, &StatePoolIdle{}, state)

		stats, ok := p.Stats(activityID)
		require.True(t, ok)
		require.Equal(t, 1, stats.Requests)
		require.Equal(t, 1, stats.Success)
	})

	t.Run("resume sends next request", func(t *testing.T) {
		p, _ := newPausedPool(t)
		p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
			ActivityID:  activityID,
			NodeID:      a,
			CloserNodes: []tiny.Node{c},
		})

		require.True(t, p.Resume(activityID))
		state := p.Advance(ctx, epoch, &EventPoolPoll{})
		require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
		require.Equal(t, c, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)
	})

	t.Run("idle paused query frees pool slot", func(t *testing.T) {
		p, _ := newPausedPool(t)

		// with its request outstanding the paused query holds the only slot
		state := p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
			ActivityID: "second",
			Target:     target,
			Seed:       []tiny.Node{a},
		})
		require.IsType(t, &StatePoolWaitingAtCapacity{}, state)

		// once the response arrives the paused query has nothing outstanding
		state = p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
			ActivityID:  activityID,
			NodeID:      a,
			CloserNodes: []tiny.Node{c},
		})
		require.IsType(t, &StatePoolFindCloser[tiny.Key, tiny.Node]{}, state)
		require.Equal(t, coordt.ActivityID("second"), state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).ActivityID)
	})

	t.Run("finishes when walk completes", func(t *testing.T) {
		p, _ := newPausedPool(t)

		// a answers without closer nodes, so the query has nothing left to contact
		state := p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
			ActivityID: activityID,
			NodeID:     a,
		})
		require.IsType(t, &StatePoolQueryFinished[tiny.Key, tiny.Node]{}, state)
	})

	t.Run("times out", func(t *testing.T) {
		p, timeout := newPausedPool(t)
		p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
			ActivityID:  activityID,
			NodeID:      a,
			CloserNodes: []tiny.Node{c},
		})

		state := p.Advance(ctx, epoch, &EventPoolPoll{})
		require.IsType(t, &StatePoolIdle{}, state)
		require.Equal(t, epoch.Add(timeout), state.(*StatePoolIdle).NextDue)

		state = p.Advance(ctx, epoch.Add(timeout+time.Second), &EventPoolPoll{})
		require.IsType(t, &StatePoolQueryTimeout{}, state)
	})

	t.Run("stops", func(t *testing.T) {
		p, _ := newPausedPool(t)
		state := p.Advance(ctx, epoch, &EventPoolStopQuery{ActivityID: activityID})
		require.IsType(t, &StatePoolQueryFinished[tiny.Key, tiny.Node]{}, state)
	})
}

// TestPoolAddQueryFailure checks that a query that cannot be added is reported as failed, and
// that the query already running under the same id is unaffected.
func TestPoolAddQueryFailure(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	activityID := coordt.ActivityID("dup")

	testCases := []struct {
		name string
		add  PoolEvent
	}{
		{
			name: "find closer",
			add:  &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: activityID, Target: target, Seed: []tiny.Node{a}},
		},
		{
			name: "message",
			add:  &EventPoolAddQuery[tiny.Key, tiny.Node, tiny.Message]{ActivityID: activityID, Target: target, Message: tiny.Message{Content: "msg"}, Seed: []tiny.Node{a}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), DefaultPoolConfig())
			require.NoError(t, err)

			state := p.Advance(ctx, epoch, tc.add)
			require.NotNil(t, state)
			_, failed := state.(*StatePoolQueryFailure)
			require.False(t, failed)

			// a second query under the same id cannot be added
			state = p.Advance(ctx, epoch, tc.add)
			require.IsType(t, &StatePoolQueryFailure{}, state)
			stf := state.(*StatePoolQueryFailure)
			require.Equal(t, activityID, stf.ActivityID)
			require.ErrorIs(t, stf.Error, ErrDuplicateQuery)

			// the first query is still running
			_, ok := p.Stats(activityID)
			require.True(t, ok)
		})
	}
}

// drainRequests advances p with polls, starting from state, and returns the number of requests
// each query sent before the pool returned a state other than a request.
func drainRequests(t *testing.T, p *Pool[tiny.Key, tiny.Node, tiny.Message], state PoolState) map[coordt.ActivityID]int {
	t.Helper()
	sent := map[coordt.ActivityID]int{}
	for {
		switch st := state.(type) {
		case *StatePoolFindCloser[tiny.Key, tiny.Node]:
			sent[st.ActivityID]++
		case *StatePoolSendMessage[tiny.Key, tiny.Node, tiny.Message]:
			sent[st.ActivityID]++
		default:
			return sent
		}
		state = p.Advance(context.Background(), epoch, &EventPoolPoll{})
	}
}

// seedNodes returns n nodes with keys 1 to n.
func seedNodes(n int) []tiny.Node {
	var nodes []tiny.Node
	for k := range n {
		nodes = append(nodes, tiny.NewNode(tiny.Key(k+1)))
	}
	return nodes
}

// TestPoolQueryRequestConcurrency checks that a query added with its own request concurrency
// sends that many requests before any response, and that zero uses the pool's QueryConcurrency.
func TestPoolQueryRequestConcurrency(t *testing.T) {
	testCases := []struct {
		name               string
		message            bool
		requestConcurrency int
		seeds              int
		want               int
	}{
		{name: "zero uses pool default", requestConcurrency: 0, seeds: 10, want: 3},
		{name: "above pool default", requestConcurrency: 5, seeds: 10, want: 5},
		{name: "below pool default", requestConcurrency: 1, seeds: 10, want: 1},
		{name: "more than seeds", requestConcurrency: 10, seeds: 4, want: 4},
		{name: "message query above pool default", message: true, requestConcurrency: 5, seeds: 10, want: 5},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultPoolConfig()
			cfg.QueryConcurrency = 3
			p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
			require.NoError(t, err)

			activityID := coordt.ActivityID("test")
			var add PoolEvent = &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
				ActivityID:         activityID,
				Target:             tiny.Key(0),
				Seed:               seedNodes(tc.seeds),
				RequestConcurrency: tc.requestConcurrency,
			}
			if tc.message {
				add = &EventPoolAddQuery[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID:         activityID,
					Target:             tiny.Key(0),
					Message:            tiny.Message{Content: "msg"},
					Seed:               seedNodes(tc.seeds),
					RequestConcurrency: tc.requestConcurrency,
				}
			}

			sent := drainRequests(t, p, p.Advance(context.Background(), epoch, add))
			require.Equal(t, map[coordt.ActivityID]int{activityID: tc.want}, sent)
		})
	}
}

// TestPoolQueryRequestConcurrencyNegative checks that a query added with a negative request
// concurrency is refused.
func TestPoolQueryRequestConcurrencyNegative(t *testing.T) {
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), DefaultPoolConfig())
	require.NoError(t, err)

	state := p.Advance(context.Background(), epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID:         "test",
		Target:             tiny.Key(0),
		Seed:               seedNodes(4),
		RequestConcurrency: -1,
	})
	require.IsType(t, &StatePoolQueryFailure{}, state)
	require.Error(t, state.(*StatePoolQueryFailure).Error)

	_, ok := p.Stats("test")
	require.False(t, ok)
}

// TestPoolQueriesKeepOwnRequestConcurrency checks that two queries in one pool each send up to
// their own request concurrency, and that a query given a response sends again up to its own
// limit rather than the pool's.
func TestPoolQueriesKeepOwnRequestConcurrency(t *testing.T) {
	cfg := DefaultPoolConfig()
	cfg.QueryConcurrency = 3
	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	seeds := seedNodes(10)
	sent := drainRequests(t, p, p.Advance(context.Background(), epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID:         "two",
		Target:             tiny.Key(0),
		Seed:               seeds,
		RequestConcurrency: 2,
	}))
	require.Equal(t, map[coordt.ActivityID]int{"two": 2}, sent)

	sent = drainRequests(t, p, p.Advance(context.Background(), epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{
		ActivityID:         "six",
		Target:             tiny.Key(0),
		Seed:               seeds,
		RequestConcurrency: 6,
	}))
	require.Equal(t, map[coordt.ActivityID]int{"six": 6}, sent)

	// one response to the query limited to six frees one slot, which it fills again; the query
	// limited to two sends nothing more
	sent = drainRequests(t, p, p.Advance(context.Background(), epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{
		ActivityID: "six",
		NodeID:     seeds[0],
	}))
	require.Equal(t, map[coordt.ActivityID]int{"six": 1}, sent)
}

// advanceCounter counts the query advances a pool makes through the spans each advance starts.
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

// since returns the number of query advances made since it was last called.
func (c *advanceCounter) since() int {
	n := 0
	for _, s := range c.recorder.Ended() {
		if s.Name() == "Query.Advance" {
			n++
		}
	}
	d := n - c.seen
	c.seen = n
	return d
}

// TestPoolAdvancesOnlyQueriesThatCanProgress checks that the pool advances a query that has just
// sent a request or has been given an event, and leaves a query waiting on its requests alone.
func TestPoolAdvancesOnlyQueriesThatCanProgress(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 3
	cfg.QueryConcurrency = 2
	cfg.RequestTimeout = time.Minute
	cfg.Timeout = time.Hour
	advances := newAdvanceCounter(t, cfg)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00000011) // 3, closer to the target than a
	c := tiny.NewNode(0b00000101) // 5

	// the first query sends to b, then to a when polled, then waits on both
	state := p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: "first", Target: target, Seed: []tiny.Node{a, b}})
	require.Equal(t, b, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.Equal(t, a, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	advances.since()

	// adding a second query advances only the new query
	state = p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: "second", Target: target, Seed: []tiny.Node{c}})
	require.Equal(t, coordt.ActivityID("second"), state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).ActivityID)
	require.Equal(t, 1, advances.since())

	// the second query, having just sent a request, is polled once more and then waits
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	require.Equal(t, 1, advances.since())

	// with both queries waiting and nothing due, a poll advances neither
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	require.Equal(t, epoch.Add(time.Minute), state.(*StatePoolWaitingWithCapacity).NextDue)
	require.Equal(t, 0, advances.since())

	// a response to the first query advances only that query, which still waits on a
	state = p.Advance(ctx, epoch, &EventPoolNodeResponse[tiny.Key, tiny.Node]{ActivityID: "first", NodeID: b})
	require.IsType(t, &StatePoolWaitingWithCapacity{}, state)
	require.Equal(t, 1, advances.since())
}

// TestPoolAdvancesWaitingQueryAtRequestDeadline checks that a waiting query is left alone until
// its earliest request deadline, and is advanced from that instant on.
func TestPoolAdvancesWaitingQueryAtRequestDeadline(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1
	cfg.QueryConcurrency = 1
	cfg.RequestTimeout = time.Minute
	cfg.Timeout = time.Hour
	advances := newAdvanceCounter(t, cfg)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4
	b := tiny.NewNode(0b00000011) // 3, closer to the target than a

	state := p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: "q", Target: target, Seed: []tiny.Node{a, b}})
	require.Equal(t, b, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)
	state = p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	advances.since()

	// before the request deadline the query is not advanced
	state = p.Advance(ctx, epoch.Add(30*time.Second), &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	require.Equal(t, epoch.Add(time.Minute), state.(*StatePoolWaitingAtCapacity).NextDue)
	require.Equal(t, 0, advances.since())

	// at the deadline the query is advanced, though the request has not yet passed it
	state = p.Advance(ctx, epoch.Add(time.Minute), &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	require.Equal(t, 1, advances.since())

	// once the deadline has passed, b is unresponsive and the query moves on to a
	state = p.Advance(ctx, epoch.Add(time.Minute+time.Nanosecond), &EventPoolPoll{})
	require.Equal(t, a, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).NodeID)
	require.Equal(t, 1, advances.since())
}

// TestPoolCountsWaitingQueriesTowardsConcurrency checks that queries the pool does not advance
// still count towards its concurrency, so a new query waits for a free slot.
func TestPoolCountsWaitingQueriesTowardsConcurrency(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2
	cfg.QueryConcurrency = 1
	advances := newAdvanceCounter(t, cfg)

	p, err := NewPool[tiny.Key, tiny.Node, tiny.Message](tiny.NewNode(0), cfg)
	require.NoError(t, err)

	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4

	for _, id := range []coordt.ActivityID{"first", "second"} {
		state := p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: id, Target: target, Seed: []tiny.Node{a}})
		require.Equal(t, id, state.(*StatePoolFindCloser[tiny.Key, tiny.Node]).ActivityID)
	}
	state := p.Advance(ctx, epoch, &EventPoolPoll{})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	advances.since()

	// both running queries wait without being advanced and fill the pool, so the third waits
	state = p.Advance(ctx, epoch, &EventPoolAddFindCloserQuery[tiny.Key, tiny.Node]{ActivityID: "third", Target: target, Seed: []tiny.Node{a}})
	require.IsType(t, &StatePoolWaitingAtCapacity{}, state)
	require.Equal(t, 0, advances.since())

	stats, ok := p.Stats("third")
	require.True(t, ok)
	require.Equal(t, 0, stats.Requests)
}

// TestPoolMatchesPollingEveryQuery drives two pools in lockstep through the same random sequence
// of responses, failures, clock steps, pauses and resumes. The reference pool has every query
// marked as not waiting before each advance, so it polls every query as the pool did before
// waiting queries were skipped. Every state the two return must be equal.
func TestPoolMatchesPollingEveryQuery(t *testing.T) {
	net := newBenchNetwork(500)
	unreachable := func(n benchNode) bool { return n.Key()%7 == 0 }

	for seed := range uint64(30) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(seed, 11))
			queries := 1 + rng.IntN(20)
			cfg := &PoolConfig{
				Concurrency:      1 + rng.IntN(queries),
				Timeout:          2 * time.Minute,
				Replication:      benchK,
				QueryConcurrency: 1 + rng.IntN(4),
				RequestTimeout:   10 * time.Second,
				Tracer:           coordt.NoopTracer(),
			}
			type noMsg = coordt.NoMessage[kadtest.Key32, benchNode]
			fast, err := NewPool[kadtest.Key32, benchNode, noMsg](benchSelf, cfg)
			require.NoError(t, err)
			ref, err := NewPool[kadtest.Key32, benchNode, noMsg](benchSelf, cfg)
			require.NoError(t, err)

			now := epoch
			advance := func(ev PoolEvent) PoolState {
				for _, qry := range ref.queries {
					qry.waiting = false
				}
				want := ref.Advance(ctx, now, ev)
				got := fast.Advance(ctx, now, ev)
				require.Equal(t, want, got)
				return got
			}

			type request struct {
				id     coordt.ActivityID
				target kadtest.Key32
				node   benchNode
			}
			var pending []request
			ids := make([]coordt.ActivityID, queries)
			targets := make(map[coordt.ActivityID]kadtest.Key32, queries)
			ended := 0
			handle := func(st PoolState) bool {
				switch st := st.(type) {
				case *StatePoolFindCloser[kadtest.Key32, benchNode]:
					pending = append(pending, request{id: st.ActivityID, target: st.Target, node: st.NodeID})
				case *StatePoolQueryFinished[kadtest.Key32, benchNode], *StatePoolQueryTimeout:
					ended++
				case *StatePoolQueryFailure:
					t.Fatalf("query could not be added: %v", st.Error)
				default:
					return false
				}
				return true
			}

			for i := range ids {
				ids[i] = coordt.ActivityID(fmt.Sprintf("q%d", i))
				targets[ids[i]] = kadtest.Key32(rng.Uint32())
				handle(advance(&EventPoolAddFindCloserQuery[kadtest.Key32, benchNode]{
					ActivityID: ids[i],
					Target:     targets[ids[i]],
					Seed:       net.answer(benchSelf, targets[ids[i]]),
				}))
			}

			var ev PoolEvent = &EventPoolPoll{}
			for step := 0; ended < queries; step++ {
				require.Less(t, step, 100000, "queries did not end")
				if handle(advance(ev)) {
					ev = &EventPoolPoll{}
					continue
				}
				ev = &EventPoolPoll{}
				switch r := rng.IntN(10); {
				case r == 0:
					id := ids[rng.IntN(queries)]
					if rng.IntN(2) == 0 {
						require.Equal(t, ref.Pause(id), fast.Pause(id))
					} else {
						require.Equal(t, ref.Resume(id), fast.Resume(id))
					}
				case r < 3 || len(pending) == 0:
					now = now.Add(time.Duration(rng.IntN(6)) * time.Second)
				default:
					i := rng.IntN(len(pending))
					req := pending[i]
					pending = slices.Delete(pending, i, i+1)
					if unreachable(req.node) {
						ev = &EventPoolNodeFailure[kadtest.Key32, benchNode]{ActivityID: req.id, NodeID: req.node, Error: errors.New("unreachable")}
					} else {
						ev = &EventPoolNodeResponse[kadtest.Key32, benchNode]{ActivityID: req.id, NodeID: req.node, CloserNodes: net.answer(req.node, req.target)}
					}
				}
			}
		})
	}
}
