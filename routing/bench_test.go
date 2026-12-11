package routing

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
	"github.com/ipfs/go-libdht/kad/triert"
)

type benchNode = *kadtest.ID[kadtest.Key32]

// BenchmarkInclude measures the include state machine with a routing table of 20, 200 and 2000
// nodes. For a new candidate an operation is the candidate's arrival, its connectivity check
// succeeding, and its removal from the table again so the table keeps its size. For a candidate
// already in the table an operation is its arrival alone.
func BenchmarkInclude(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	for _, n := range []int{20, 200, 2000} {
		rng := rand.New(rand.NewPCG(8, uint64(n)))
		nodes := benchNodes(rng, n+1)
		known, fresh := nodes[:n], nodes[n]

		b.Run(fmt.Sprintf("rt=%d/candidate=new", n), func(b *testing.B) {
			rt := benchTable(b, known)
			in, err := NewInclude(rt, nil)
			if err != nil {
				b.Fatalf("new include: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, ok := in.Advance(ctx, now, &EventIncludeAddCandidate[kadtest.Key32, benchNode]{NodeID: fresh}).(*StateIncludeConnectivityCheck[kadtest.Key32, benchNode]); !ok {
					b.Fatal("include did not check the candidate")
				}
				if _, ok := in.Advance(ctx, now, &EventIncludeConnectivityCheckSuccess[kadtest.Key32, benchNode]{NodeID: fresh}).(*StateIncludeRoutingUpdated[kadtest.Key32, benchNode]); !ok {
					b.Fatal("include did not add the candidate")
				}
				rt.RemoveKey(fresh.Key())
			}
		})

		b.Run(fmt.Sprintf("rt=%d/candidate=known", n), func(b *testing.B) {
			rt := benchTable(b, known)
			in, err := NewInclude(rt, nil)
			if err != nil {
				b.Fatalf("new include: %v", err)
			}
			events := make([]IncludeEvent, n)
			for i, node := range known {
				events[i] = &EventIncludeAddCandidate[kadtest.Key32, benchNode]{NodeID: node}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				in.Advance(ctx, now, events[i%n])
			}
		})
	}
}

// BenchmarkBootstrap measures a poll of an idle bootstrap whose routing table of 20, 200 and 2000
// nodes holds at least its minimum population, which is the poll the routing behaviour makes on
// every pass of the event loop. The clock is held still, so every poll after the first falls
// within the population check interval.
func BenchmarkBootstrap(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	for _, n := range []int{20, 200, 2000} {
		rng := rand.New(rand.NewPCG(11, uint64(n)))
		nodes := benchNodes(rng, n)

		b.Run(fmt.Sprintf("rt=%d", n), func(b *testing.B) {
			self := kadtest.NewID(kadtest.Key32(0))
			bs, err := NewBootstrap(self, benchTable(b, nodes), nodes[:1], DefaultBootstrapConfig())
			if err != nil {
				b.Fatalf("new bootstrap: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, ok := bs.Advance(ctx, now, &EventBootstrapPoll{}).(*StateBootstrapIdle); !ok {
					b.Fatal("bootstrap did not stay idle")
				}
			}
		})
	}
}

// BenchmarkProbe measures the probe state machine holding every node of a routing table of 20,
// 200 and 2000 nodes. A check is the previous check succeeding and the next due node's check
// starting; the clock runs fast enough that every node is always due. A notification is word from elsewhere, such as a query response,
// that a node in the table is reachable.
func BenchmarkProbe(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{20, 200, 2000} {
		rng := rand.New(rand.NewPCG(9, uint64(n)))
		nodes := benchNodes(rng, n)
		cfg := DefaultProbeConfig()

		newProbe := func(b *testing.B, now time.Time) *Probe[kadtest.Key32, benchNode] {
			p, err := NewProbe(benchTable(b, nodes), cfg)
			if err != nil {
				b.Fatalf("new probe: %v", err)
			}
			for _, nd := range nodes {
				p.Advance(ctx, now, &EventProbeAdd[kadtest.Key32, benchNode]{NodeID: nd})
			}
			return p
		}

		b.Run(fmt.Sprintf("rt=%d/op=check", n), func(b *testing.B) {
			now := time.Now()
			p := newProbe(b, now)
			now = now.Add(cfg.CheckInterval)
			var ev ProbeEvent = &EventProbePoll{}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				now = now.Add(2 * cfg.CheckInterval / time.Duration(n))
				st, ok := p.Advance(ctx, now, ev).(*StateProbeConnectivityCheck[kadtest.Key32, benchNode])
				if !ok {
					st, ok = p.Advance(ctx, now, &EventProbePoll{}).(*StateProbeConnectivityCheck[kadtest.Key32, benchNode])
				}
				if !ok {
					b.Fatal("probe did not start a check")
				}
				ev = &EventProbeConnectivityCheckSuccess[kadtest.Key32, benchNode]{NodeID: st.NodeID}
			}
		})

		b.Run(fmt.Sprintf("rt=%d/op=notify", n), func(b *testing.B) {
			now := time.Now()
			p := newProbe(b, now)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				p.Advance(ctx, now, &EventProbeNotifyConnectivity[kadtest.Key32, benchNode]{NodeID: nodes[i%n]})
			}
		})
	}
}

// BenchmarkExplore measures one explore cycle, from the poll that starts the query for a cpl to
// the query finishing, in a simulated network of 2000 nodes whose nodes answer at once with the
// closest nodes in their own routing tables. The cycles walk the cpls in turn.
func BenchmarkExplore(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	net := newBenchNetwork(2000)
	self := kadtest.NewID(kadtest.Key32(0))
	rt := benchTable(b, net.table(self))
	cplFn := func(k kadtest.Key32, cpl int) (benchNode, error) {
		return kadtest.NewID(k ^ kadtest.Key32(1<<(31-cpl))), nil
	}
	cfg := DefaultExploreConfig()
	ex, err := NewExplore(self, rt, cplFn, NewNoWaitExploreSchedule(10), cfg)
	if err != nil {
		b.Fatalf("new explore: %v", err)
	}

	cycle := func() int {
		var inFlight []benchNode
		var target kadtest.Key32
		var ev ExploreEvent = &EventExplorePoll{}
		for {
			switch st := ex.Advance(ctx, now, ev).(type) {
			case *StateExploreFindCloser[kadtest.Key32, benchNode]:
				target = st.Target
				inFlight = append(inFlight, st.NodeID)
				ev = &EventExplorePoll{}
			case *StateExploreQueryFinished[kadtest.Key32, benchNode]:
				return st.Stats.Requests
			case *StateExploreWaiting:
				if len(inFlight) == 0 {
					b.Fatal("explore is waiting with nothing in flight")
				}
				head := inFlight[0]
				inFlight = inFlight[1:]
				ev = &EventExploreFindCloserResponse[kadtest.Key32, benchNode]{NodeID: head, CloserNodes: net.answer(head, target)}
			default:
				b.Fatalf("unexpected explore state %T", st)
			}
		}
	}

	for range 22 {
		cycle()
	}
	requests := 0
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		requests += cycle()
	}
	b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
}

func benchTable(b *testing.B, nodes []benchNode) *triert.TrieRT[kadtest.Key32, benchNode] {
	b.Helper()
	rt, err := triert.New(kadtest.NewID(kadtest.Key32(0)), nil)
	if err != nil {
		b.Fatalf("new routing table: %v", err)
	}
	for _, nd := range nodes {
		rt.AddNode(nd)
	}
	return rt
}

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

// benchK is the number of nodes a simulated node keeps in each routing table bucket and returns
// in an answer.
const benchK = 20

// benchNetwork is a simulated network whose nodes answer a request with the nodes closest to the
// target in their own routing table. Tables and answers are computed on first use and kept.
type benchNetwork struct {
	nodes   []benchNode
	tables  map[kadtest.Key32][]benchNode
	answers map[[2]kadtest.Key32][]benchNode
}

func newBenchNetwork(n int) *benchNetwork {
	return &benchNetwork{
		nodes:   benchNodes(rand.New(rand.NewPCG(10, uint64(n))), n),
		tables:  make(map[kadtest.Key32][]benchNode),
		answers: make(map[[2]kadtest.Key32][]benchNode),
	}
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
