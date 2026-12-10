package publish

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
)

type benchNode = *kadtest.ID[kadtest.Key32]

// benchMsg is a record message for 32-bit keys.
type benchMsg struct {
	target kadtest.Key32
}

func (m *benchMsg) Target() kadtest.Key32    { return m.target }
func (m *benchMsg) CloserNodes() []benchNode { return nil }

// BenchmarkStrategy measures each publish strategy storing one record with 20 nodes, from its
// start to its finished state, in a simulated network of 2000 nodes whose nodes answer at once.
// The follow-up and optimistic strategies find the nodes with a lookup; the static strategy is
// given the 20 closest nodes and a quorum of all of them.
func BenchmarkStrategy(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	net := newBenchNetwork(2000)
	self := kadtest.NewID(kadtest.Key32(0))

	strategies := []struct {
		name string
		new  func(b *testing.B, msg *benchMsg) Publish
	}{
		{"followup", func(b *testing.B, msg *benchMsg) Publish {
			p, err := NewFollowUp(self, benchActivityID, msg, net.answer(self, msg.target), nil)
			if err != nil {
				b.Fatalf("new follow-up: %v", err)
			}
			return p
		}},
		{"optimistic", func(b *testing.B, msg *benchMsg) Publish {
			p, err := NewOptimistic(self, benchActivityID, msg, net.answer(self, msg.target), len(net.nodes), nil)
			if err != nil {
				b.Fatalf("new optimistic: %v", err)
			}
			return p
		}},
		{"static", func(b *testing.B, msg *benchMsg) Publish {
			nodes := net.closest(msg.target)
			p, err := NewStatic(benchActivityID, msg, nodes, len(nodes), nil)
			if err != nil {
				b.Fatalf("new static: %v", err)
			}
			return p
		}},
	}

	type pending struct {
		node  benchNode
		store bool
	}
	for _, s := range strategies {
		b.Run("strategy="+s.name, func(b *testing.B) {
			run := func(target kadtest.Key32) (lookups, stores int) {
				msg := &benchMsg{target: target}
				p := s.new(b, msg)
				var inFlight []pending
				var ev PublishEvent = &EventPublishStart[kadtest.Key32, benchNode]{Target: target}
				for {
					switch st := p.Advance(ctx, now, ev).(type) {
					case *StatePublishFindCloser[kadtest.Key32, benchNode]:
						lookups++
						inFlight = append(inFlight, pending{node: st.NodeID})
						ev = &EventPublishPoll{}
					case *StatePublishStoreRecord[kadtest.Key32, benchNode, *benchMsg]:
						stores++
						inFlight = append(inFlight, pending{node: st.NodeID, store: true})
						ev = &EventPublishPoll{}
					case *StatePublishFinished[kadtest.Key32, benchNode]:
						return lookups, stores
					case *StatePublishWaiting:
						if len(inFlight) == 0 {
							b.Fatal("publish is waiting with nothing in flight")
						}
						head := inFlight[0]
						inFlight = inFlight[1:]
						if head.store {
							ev = &EventPublishStoreRecordSuccess[kadtest.Key32, benchNode, *benchMsg]{NodeID: head.node, Request: msg}
						} else {
							ev = &EventPublishNodeResponse[kadtest.Key32, benchNode]{NodeID: head.node, CloserNodes: net.answer(head.node, target)}
						}
					default:
						b.Fatalf("unexpected publish state %T", st)
					}
				}
			}

			for _, target := range net.targets {
				run(target)
			}
			lookups, stores := 0, 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				l, s := run(net.targets[i%len(net.targets)])
				lookups += l
				stores += s
			}
			b.ReportMetric(float64(lookups)/float64(b.N), "lookups/op")
			b.ReportMetric(float64(stores)/float64(b.N), "stores/op")
		})
	}
}

// BenchmarkRegion measures publishing every key of a region of 10,000 and 100,000 keys with the
// 20 closest of the region's 40 nodes, from the first poll to the finished state, with every
// store succeeding at once.
func BenchmarkRegion(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	rng := rand.New(rand.NewPCG(11, 0))
	self := kadtest.NewID(kadtest.Key32(0))
	nodes := benchNodes(rng, 40)
	record := func(k kadtest.Key32) *benchMsg { return &benchMsg{target: k} }

	for _, n := range []int{10_000, 100_000} {
		keys := make([]kadtest.Key32, n)
		for i := range keys {
			keys[i] = kadtest.Key32(rng.Uint32())
		}
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			stores := 0
			b.ReportAllocs()
			for range b.N {
				rp, err := NewRegionPublish(benchActivityID, self, keys, nodes, record, nil)
				if err != nil {
					b.Fatalf("new region publish: %v", err)
				}
				var inFlight []*StateRegionStoreRecord[kadtest.Key32, benchNode, *benchMsg]
				var ev RegionEvent = &EventRegionPoll{}
			run:
				for {
					switch st := rp.Advance(ctx, now, ev).(type) {
					case *StateRegionStoreRecord[kadtest.Key32, benchNode, *benchMsg]:
						stores++
						inFlight = append(inFlight, st)
						ev = &EventRegionPoll{}
					case *StateRegionFinished[kadtest.Key32, benchNode]:
						break run
					case *StateRegionWaiting:
						if len(inFlight) == 0 {
							b.Fatal("region is waiting with nothing in flight")
						}
						head := inFlight[0]
						inFlight = inFlight[1:]
						ev = &EventRegionStoreRecordSuccess[kadtest.Key32, benchNode, *benchMsg]{ActivityID: head.ActivityID, NodeID: head.NodeID, Request: head.Message}
					default:
						b.Fatalf("unexpected region state %T", st)
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
			b.ReportMetric(float64(stores)/float64(b.N*n), "stores/key")
		})
	}
}

const benchActivityID = "bench"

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
	targets []kadtest.Key32
	tables  map[kadtest.Key32][]benchNode
	answers map[[2]kadtest.Key32][]benchNode
}

func newBenchNetwork(n int) *benchNetwork {
	rng := rand.New(rand.NewPCG(12, uint64(n)))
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

func (net *benchNetwork) closest(target kadtest.Key32) []benchNode {
	return net.nearest(net.nodes, target)
}

func (net *benchNetwork) nearest(from []benchNode, target kadtest.Key32) []benchNode {
	a := slices.Clone(from)
	slices.SortFunc(a, func(x, y benchNode) int {
		return cmp.Compare(uint32(x.Key()^target), uint32(y.Key()^target))
	})
	return a[:min(benchK, len(a))]
}

func (net *benchNetwork) answer(n benchNode, target kadtest.Key32) []benchNode {
	ak := [2]kadtest.Key32{n.Key(), target}
	if a, ok := net.answers[ak]; ok {
		return a
	}
	a := net.nearest(net.table(n), target)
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
