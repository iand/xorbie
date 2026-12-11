package query

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/kadtest"
	"github.com/ipfs/go-libdht/kad/trie"
	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

var (
	_ NodeIter[tiny.Key, tiny.Node] = (*ClosestNodesIter[tiny.Key, tiny.Node])(nil)
	_ NodeIter[tiny.Key, tiny.Node] = (*SequentialIter[tiny.Key, tiny.Node])(nil)
)

// TestNodeIterAll checks the order in which each iterator yields its nodes, and that it stops
// yielding when the loop over it ends early.
func TestNodeIterAll(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4, distance 5
	b := tiny.NewNode(0b00001000) // 8, distance 9
	c := tiny.NewNode(0b00010000) // 16, distance 17
	d := tiny.NewNode(0b00100000) // 32, distance 33

	kinds := []struct {
		name  string
		new   func() NodeIter[tiny.Key, tiny.Node]
		order []tiny.Node // the order expected when nodes are added as b, d, a, c
	}{
		{
			name:  "closest",
			new:   func() NodeIter[tiny.Key, tiny.Node] { return NewClosestNodesIter[tiny.Key, tiny.Node](target) },
			order: []tiny.Node{a, b, c, d},
		},
		{
			name:  "sequential",
			new:   func() NodeIter[tiny.Key, tiny.Node] { return NewSequentialIter[tiny.Key, tiny.Node]() },
			order: []tiny.Node{b, d, a, c},
		},
	}

	limits := []struct {
		name  string
		limit int // the number of nodes after which the loop breaks, zero to run to the end
		want  int // the number of nodes the loop sees
	}{
		{name: "all", limit: 0, want: 4},
		{name: "break after first", limit: 1, want: 1},
		{name: "break after three", limit: 3, want: 3},
	}

	for _, kind := range kinds {
		t.Run(kind.name+"/empty", func(t *testing.T) {
			for range kind.new().All() {
				t.Fatal("empty iterator yielded a node")
			}
		})
		for _, lc := range limits {
			t.Run(kind.name+"/"+lc.name, func(t *testing.T) {
				it := kind.new()
				for _, n := range []tiny.Node{b, d, a, c} {
					it.Add(&NodeStatus[tiny.Key, tiny.Node]{NodeID: n})
				}

				var got []tiny.Node
				for ns := range it.All() {
					got = append(got, ns.NodeID)
					if len(got) == lc.limit {
						break
					}
				}
				require.Equal(t, kind.order[:lc.want], got)
			})
		}
	}
}

// sortedIter is a reference iterator that orders every node it holds by distance from the target
// before yielding any, as ClosestNodesIter did before it walked its trie.
type sortedIter[K kad.Key[K], N kad.NodeID[K]] struct {
	*ClosestNodesIter[K, N]
}

func (si sortedIter[K, N]) All() iter.Seq[*NodeStatus[K, N]] {
	return func(yield func(*NodeStatus[K, N]) bool) {
		for _, e := range trie.Closest(si.nodes, si.target, si.nodes.Size()) {
			if !yield(e.Data) {
				return
			}
		}
	}
}

// TestQueryWalkMatchesSortedIter drives pairs of queries in lockstep through the same random
// sequence of responses, failures and clock steps in a simulated network. One query of each pair
// uses ClosestNodesIter and the other the sortedIter reference. Every state the two return must be
// equal, and each waiting state must report the earliest deadline of all the nodes the query is
// waiting on.
func TestQueryWalkMatchesSortedIter(t *testing.T) {
	net := newBenchNetwork(500)
	unreachable := func(n benchNode) bool { return n.Key()%5 == 0 }
	errUnreachable := errors.New("unreachable")
	type noMsg = coordt.NoMessage[kadtest.Key32, benchNode]

	for seed := range uint64(100) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(seed, 13))
			cfg := &QueryConfig{
				Concurrency:    1 + rng.IntN(5),
				NumResults:     1 + rng.IntN(benchK),
				RequestTimeout: 10 * time.Second,
				Timeout:        2 * time.Minute,
				Tracer:         coordt.NoopTracer(),
			}
			target := kadtest.Key32(rng.Uint32())
			seeds := net.answer(benchSelf, target)
			prefixLen := rng.IntN(9)
			walkIter := NewClosestNodesIter[kadtest.Key32, benchNode](target)
			refIter := sortedIter[kadtest.Key32, benchNode]{NewClosestNodesIter[kadtest.Key32, benchNode](target)}

			newQuery := func(it NodeIter[kadtest.Key32, benchNode]) *Query[kadtest.Key32, benchNode, noMsg] {
				var q *Query[kadtest.Key32, benchNode, noMsg]
				var err error
				if seed%3 == 0 {
					q, err = NewCoverageQuery[kadtest.Key32, benchNode, noMsg](benchSelf, "q", target, prefixLen, it, seeds, cfg)
				} else {
					q, err = NewFindCloserQuery[kadtest.Key32, benchNode, noMsg](benchSelf, "q", target, it, seeds, cfg)
				}
				require.NoError(t, err)
				return q
			}
			walk := newQuery(walkIter)
			ref := newQuery(refIter)

			now := epoch
			var pending []benchNode
			var ev QueryEvent = &EventQueryPoll{}
			for step := 0; ; step++ {
				require.Less(t, step, 100000, "query did not end")
				want := ref.Advance(ctx, now, ev)
				got := walk.Advance(ctx, now, ev)
				require.Equal(t, want, got)

				ev = &EventQueryPoll{}
				switch st := got.(type) {
				case *StateQueryFindCloser[kadtest.Key32, benchNode]:
					pending = append(pending, st.NodeID)
					continue
				case *StateQueryFinished[kadtest.Key32, benchNode], *StateQueryTimeout:
					return
				case *StateQueryWaitingAtCapacity:
					require.Equal(t, earliestWaiting(walkIter), st.NextDue)
				case *StateQueryWaitingWithCapacity:
					require.Equal(t, earliestWaiting(walkIter), st.NextDue)
				default:
					t.Fatalf("unexpected query state %T", st)
				}

				if r := rng.IntN(10); r < 3 || len(pending) == 0 {
					now = now.Add(time.Duration(rng.IntN(8)) * time.Second)
					continue
				}
				i := rng.IntN(len(pending))
				n := pending[i]
				pending = slices.Delete(pending, i, i+1)
				switch {
				case rng.IntN(5) == 0:
					// the request is lost and the node never replies
				case unreachable(n):
					ev = &EventQueryNodeFailure[kadtest.Key32, benchNode]{NodeID: n, Error: errUnreachable}
				default:
					ev = &EventQueryNodeResponse[kadtest.Key32, benchNode]{NodeID: n, CloserNodes: net.answer(n, target)}
				}
			}
		})
	}
}

// earliestWaiting returns the earliest deadline among all the waiting nodes held by it, found
// by checking every node.
func earliestWaiting(it NodeIter[kadtest.Key32, benchNode]) time.Time {
	var earliest time.Time
	for ni := range it.All() {
		if st, ok := ni.State.(*StateNodeWaiting); ok && (earliest.IsZero() || st.Deadline.Before(earliest)) {
			earliest = st.Deadline
		}
	}
	return earliest
}
