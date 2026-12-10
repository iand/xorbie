package query

import (
	"cmp"
	"context"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/kadtest"

	"github.com/iand/xorbie/coordt"
)

type benchNode = *kadtest.ID[kadtest.Key32]

type benchQuery = Query[kadtest.Key32, benchNode, coordt.NoMessage[kadtest.Key32, benchNode]]

// BenchmarkQueryAdvance measures one advance of a find-closer query holding a given number of
// candidates. Each advance carries a response from the oldest request in flight and returns the
// next request, so it walks the candidate set from the target outward as a running query does.
// The query is rebuilt, with the timer stopped, once it has contacted every candidate.
func BenchmarkQueryAdvance(b *testing.B) {
	for _, n := range []int{20, 100, 500, 2000} {
		b.Run(fmt.Sprintf("candidates=%d", n), func(b *testing.B) {
			ctx := context.Background()
			now := time.Now()
			rng := rand.New(rand.NewPCG(1, uint64(n)))
			target := kadtest.Key32(rng.Uint32())
			seeds := benchNodes(rng, n)
			cfg := &QueryConfig{
				Concurrency:    3,
				NumResults:     n + 1,
				RequestTimeout: time.Hour,
				Timeout:        time.Hour,
				Tracer:         coordt.NoopTracer(),
			}

			var qry *benchQuery
			var inFlight []benchNode
			start := func() {
				var err error
				iter := NewClosestNodesIter[kadtest.Key32, benchNode](target)
				qry, err = NewFindCloserQuery[kadtest.Key32, benchNode, coordt.NoMessage[kadtest.Key32, benchNode]](benchSelf, "bench", target, iter, seeds, cfg)
				if err != nil {
					b.Fatalf("new query: %v", err)
				}
				inFlight = inFlight[:0]
				for range cfg.Concurrency {
					st, ok := qry.Advance(ctx, now, &EventQueryPoll{}).(*StateQueryFindCloser[kadtest.Key32, benchNode])
					if !ok {
						b.Fatalf("query did not request a node while filling its slots")
					}
					inFlight = append(inFlight, st.NodeID)
				}
			}
			start()

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				head := inFlight[0]
				inFlight = inFlight[1:]
				st := qry.Advance(ctx, now, &EventQueryNodeResponse[kadtest.Key32, benchNode]{NodeID: head})
				if fc, ok := st.(*StateQueryFindCloser[kadtest.Key32, benchNode]); ok {
					inFlight = append(inFlight, fc.NodeID)
					continue
				}
				b.StopTimer()
				start()
				b.StartTimer()
			}
		})
	}
}

// BenchmarkQuery measures a find-closer query from its first advance to its finished state in a
// simulated network of a given size. Every request is answered at once, oldest first, with the
// nodes closest to the target in the answering node's routing table.
func BenchmarkQuery(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		net := newBenchNetwork(n)
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			ctx := context.Background()
			now := time.Now()
			cfg := &QueryConfig{
				Concurrency:    3,
				NumResults:     benchK,
				RequestTimeout: time.Hour,
				Timeout:        time.Hour,
				Tracer:         coordt.NoopTracer(),
			}
			run := func(target kadtest.Key32) int {
				iter := NewClosestNodesIter[kadtest.Key32, benchNode](target)
				qry, err := NewFindCloserQuery[kadtest.Key32, benchNode, coordt.NoMessage[kadtest.Key32, benchNode]](benchSelf, "bench", target, iter, net.answer(benchSelf, target), cfg)
				if err != nil {
					b.Fatalf("new query: %v", err)
				}
				var inFlight []benchNode
				var ev QueryEvent = &EventQueryPoll{}
				for {
					switch st := qry.Advance(ctx, now, ev).(type) {
					case *StateQueryFindCloser[kadtest.Key32, benchNode]:
						inFlight = append(inFlight, st.NodeID)
						ev = &EventQueryPoll{}
					case *StateQueryFinished[kadtest.Key32, benchNode]:
						return st.Stats.Requests
					default:
						if len(inFlight) == 0 {
							b.Fatalf("query is waiting with nothing in flight: %T", st)
						}
						head := inFlight[0]
						inFlight = inFlight[1:]
						ev = &EventQueryNodeResponse[kadtest.Key32, benchNode]{NodeID: head, CloserNodes: net.answer(head, target)}
					}
				}
			}

			for _, target := range net.targets {
				run(target)
			}
			requests := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				requests += run(net.targets[i%len(net.targets)])
			}
			b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
		})
	}
}

// BenchmarkPool measures a pool running a given number of find-closer queries at once, from
// adding them to the last one finishing, in a simulated network of 1000 nodes. Requests are
// answered as in [BenchmarkQuery].
func BenchmarkPool(b *testing.B) {
	net := newBenchNetwork(1000)
	for _, queries := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("queries=%d", queries), func(b *testing.B) {
			ctx := context.Background()
			now := time.Now()
			cfg := &PoolConfig{
				Concurrency:      queries,
				Timeout:          time.Hour,
				Replication:      benchK,
				QueryConcurrency: 3,
				RequestTimeout:   time.Hour,
				Tracer:           coordt.NoopTracer(),
			}
			type request struct {
				id     coordt.ActivityID
				target kadtest.Key32
				node   benchNode
			}
			ids := make([]coordt.ActivityID, queries)
			for i := range ids {
				ids[i] = coordt.ActivityID(fmt.Sprintf("q%d", i))
			}
			run := func(first int) int {
				pool, err := NewPool[kadtest.Key32, benchNode, coordt.NoMessage[kadtest.Key32, benchNode]](benchSelf, cfg)
				if err != nil {
					b.Fatalf("new pool: %v", err)
				}
				var inFlight []request
				finished, requests := 0, 0
				handle := func(st PoolState) bool {
					switch st := st.(type) {
					case *StatePoolFindCloser[kadtest.Key32, benchNode]:
						inFlight = append(inFlight, request{id: st.ActivityID, target: st.Target, node: st.NodeID})
					case *StatePoolQueryFinished[kadtest.Key32, benchNode]:
						finished++
						requests += st.Stats.Requests
					case *StatePoolQueryFailure, *StatePoolQueryTimeout:
						b.Fatalf("unexpected pool state %T", st)
					default:
						return false
					}
					return true
				}
				for i, id := range ids {
					target := net.targets[(first+i)%len(net.targets)]
					handle(pool.Advance(ctx, now, &EventPoolAddFindCloserQuery[kadtest.Key32, benchNode]{
						ActivityID: id,
						Target:     target,
						Seed:       net.answer(benchSelf, target),
					}))
				}
				var ev PoolEvent = &EventPoolPoll{}
				for finished < queries {
					if handle(pool.Advance(ctx, now, ev)) {
						ev = &EventPoolPoll{}
						continue
					}
					if len(inFlight) == 0 {
						b.Fatalf("pool is waiting with nothing in flight and %d of %d queries finished", finished, queries)
					}
					head := inFlight[0]
					inFlight = inFlight[1:]
					ev = &EventPoolNodeResponse[kadtest.Key32, benchNode]{ActivityID: head.id, NodeID: head.node, CloserNodes: net.answer(head.node, head.target)}
				}
				return requests
			}

			run(0)
			requests := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				requests += run(i * queries)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*queries), "ns/query")
			b.ReportMetric(float64(requests)/float64(b.N*queries), "requests/query")
		})
	}
}

// BenchmarkIter measures adding a set of nodes to an iterator, walking all of them, and finding
// one by key, for each iterator kind and set size.
func BenchmarkIter(b *testing.B) {
	kinds := []struct {
		name string
		new  func(target kadtest.Key32) NodeIter[kadtest.Key32, benchNode]
	}{
		{"closest", func(target kadtest.Key32) NodeIter[kadtest.Key32, benchNode] {
			return NewClosestNodesIter[kadtest.Key32, benchNode](target)
		}},
		{"sequential", func(kadtest.Key32) NodeIter[kadtest.Key32, benchNode] {
			return NewSequentialIter[kadtest.Key32, benchNode]()
		}},
	}
	for _, kind := range kinds {
		for _, n := range []int{20, 100, 1000} {
			rng := rand.New(rand.NewPCG(2, uint64(n)))
			target := kadtest.Key32(rng.Uint32())
			nodes := benchNodes(rng, n)
			fill := func() NodeIter[kadtest.Key32, benchNode] {
				iter := kind.new(target)
				for _, nd := range nodes {
					iter.Add(&NodeStatus[kadtest.Key32, benchNode]{NodeID: nd, State: &StateNodeNotContacted{}})
				}
				return iter
			}
			b.Run(fmt.Sprintf("iter=%s/op=add/nodes=%d", kind.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					fill()
				}
			})
			b.Run(fmt.Sprintf("iter=%s/op=each/nodes=%d", kind.name, n), func(b *testing.B) {
				ctx := context.Background()
				iter := fill()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					iter.Each(ctx, func(context.Context, *NodeStatus[kadtest.Key32, benchNode]) bool { return false })
				}
			})
			b.Run(fmt.Sprintf("iter=%s/op=find/nodes=%d", kind.name, n), func(b *testing.B) {
				iter := fill()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, ok := iter.Find(nodes[i%n].Key()); !ok {
						b.Fatal("node not found")
					}
				}
			})
		}
	}
}

// benchK is the number of nodes a simulated node keeps in each routing table bucket and returns
// in an answer.
const benchK = 20

// benchNetwork is a simulated network whose nodes answer a request with the nodes closest to the
// target in their own routing table. Tables and answers are computed on first use and kept, so
// an answer costs a map lookup once a benchmark has warmed up.
type benchNetwork struct {
	nodes   []benchNode
	targets []kadtest.Key32
	tables  map[kadtest.Key32][]benchNode
	answers map[[2]kadtest.Key32][]benchNode
}

func newBenchNetwork(n int) *benchNetwork {
	rng := rand.New(rand.NewPCG(3, uint64(n)))
	net := &benchNetwork{
		nodes:   benchNodes(rng, n),
		tables:  make(map[kadtest.Key32][]benchNode),
		answers: make(map[[2]kadtest.Key32][]benchNode),
	}
	for range 32 {
		net.targets = append(net.targets, kadtest.Key32(rng.Uint32()))
	}
	return net
}

func (net *benchNetwork) answer(n benchNode, target kadtest.Key32) []benchNode {
	ak := [2]kadtest.Key32{n.Key(), target}
	if a, ok := net.answers[ak]; ok {
		return a
	}
	a := slices.Clone(net.table(n))
	slices.SortFunc(a, func(x, y benchNode) int {
		return cmp.Compare(uint32(x.Key()^target), uint32(y.Key()^target))
	})
	a = a[:min(benchK, len(a))]
	net.answers[ak] = a
	return a
}

func (net *benchNetwork) table(n benchNode) []benchNode {
	if t, ok := net.tables[n.Key()]; ok {
		return t
	}
	var buckets [33][]benchNode
	for _, m := range net.nodes {
		if m.Key() == n.Key() {
			continue
		}
		cpl := bits.LeadingZeros32(uint32(m.Key() ^ n.Key()))
		if len(buckets[cpl]) < benchK {
			buckets[cpl] = append(buckets[cpl], m)
		}
	}
	t := slices.Concat(buckets[:]...)
	net.tables[n.Key()] = t
	return t
}

var benchSelf = kadtest.NewID(kadtest.Key32(0))

func benchNodes(rng *rand.Rand, n int) []benchNode {
	seen := map[kadtest.Key32]bool{0: true}
	nodes := make([]benchNode, 0, n)
	for len(nodes) < n {
		k := kadtest.Key32(rng.Uint32())
		if seen[k] {
			continue
		}
		seen[k] = true
		nodes = append(nodes, kadtest.NewID(k))
	}
	return nodes
}
