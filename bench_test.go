package xorbie

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math/bits"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/triert"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/tiny"
)

// BenchmarkCoordinatorQuery measures a lookup through [Coordinator.QueryClosest] in a simulated
// network of 200 nodes whose router answers every request at once. It reports the passes the
// event loop makes per lookup and the time and allocation per pass, once with the noop meter and
// tracer and once with recording ones from the OpenTelemetry SDK.
func BenchmarkCoordinatorQuery(b *testing.B) {
	net := newBenchNetwork(200)
	for _, tel := range []string{"noop", "recording"} {
		b.Run("telemetry="+tel, func(b *testing.B) {
			ctx := context.Background()
			passes := benchPassCounter(b, tel)
			c := net.coordinator(b, passes.meter, passes.tracer)

			lookup := func(i int) int {
				_, stats, err := c.QueryClosest(ctx, net.targets[i%len(net.targets)], nil, &QueryOptions{NumResults: benchK})
				if err != nil {
					b.Fatalf("query: %v", err)
				}
				return stats.Requests
			}
			for i := range net.targets {
				lookup(i)
			}

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			startPasses := passes.count(b)
			requests := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				requests += lookup(i)
			}
			b.StopTimer()
			runtime.ReadMemStats(&after)
			n := float64(passes.count(b) - startPasses)

			b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
			b.ReportMetric(n/float64(b.N), "passes/op")
			b.ReportMetric(n/b.Elapsed().Seconds(), "passes/s")
			b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/n, "B/pass")
			b.ReportMetric(float64(after.Mallocs-before.Mallocs)/n, "allocs/pass")
		})
	}
}

// BenchmarkNodeHandler measures a node handler's life: creating one and closing it, a request
// through it to a router that answers at once, and its eviction once it has been idle for its
// timeout.
func BenchmarkNodeHandler(b *testing.B) {
	net := newBenchNetwork(200)
	to := net.nodes[0]
	cfg := DefaultNetworkConfig()
	cfg.Logger = slog.New(slog.DiscardHandler)

	b.Run("op=create", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			h := NewNodeHandler(to, net, newCapacity[tiny.Node](cfg.Capacity), cfg, nil)
			h.Close()
			<-h.done
		}
	})

	b.Run("op=request", func(b *testing.B) {
		ctx := context.Background()
		h := NewNodeHandler(to, net, newCapacity[tiny.Node](cfg.Capacity), cfg, nil)
		defer h.Close()
		done := benchNotify(make(chan BehaviourEvent, 1))
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			ev := &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
				ActivityID: "bench",
				To:         to,
				Target:     net.targets[i%len(net.targets)],
				Notify:     done,
			}
			if !h.Notify(ctx, ev) {
				b.Fatal("handler refused the request")
			}
			if _, ok := (<-done).(*EventGetCloserNodesSuccess[tiny.Key, tiny.Node]); !ok {
				b.Fatal("request failed")
			}
		}
	})

	b.Run("op=evict", func(b *testing.B) {
		ecfg := *cfg
		ecfg.IdleTimeout = time.Microsecond
		b.ReportAllocs()
		for range b.N {
			h := NewNodeHandler(to, net, newCapacity[tiny.Node](ecfg.Capacity), &ecfg, func(h *NodeHandler[tiny.Key, tiny.Node, tiny.Message]) bool {
				h.Close()
				return true
			})
			<-h.done
		}
	})
}

type benchNotify chan BehaviourEvent

func (n benchNotify) Notify(_ context.Context, ev BehaviourEvent) { n <- ev }

// benchK is the number of nodes a simulated node keeps in each routing table bucket and returns
// in an answer.
const benchK = 20

// benchNetwork is a simulated network of tiny nodes. It is also the router every benchmark
// coordinator uses: a request is answered at once with the nodes closest to the target in the
// receiving node's routing table, all computed when the network is built.
type benchNetwork struct {
	self    tiny.Node
	nodes   []tiny.Node
	targets []tiny.Key
	tables  map[tiny.Key][]tiny.Node
	answers map[[2]tiny.Key][]tiny.Node
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*benchNetwork)(nil)

var errBenchUnknownNode = errors.New("unknown node")

func newBenchNetwork(n int) *benchNetwork {
	rng := rand.New(rand.NewPCG(4, uint64(n)))
	net := &benchNetwork{
		self:    tiny.NewNode(0),
		tables:  make(map[tiny.Key][]tiny.Node),
		answers: make(map[[2]tiny.Key][]tiny.Node),
	}
	for _, k := range rng.Perm(255)[:n] {
		net.nodes = append(net.nodes, tiny.NewNode(tiny.Key(k+1)))
	}
	for range 32 {
		net.targets = append(net.targets, tiny.Key(rng.UintN(256)))
	}
	for _, nd := range append([]tiny.Node{net.self}, net.nodes...) {
		net.tables[nd.Key()] = net.table(nd)
	}
	for k, t := range net.tables {
		for target := range 256 {
			a := slices.Clone(t)
			slices.SortFunc(a, func(x, y tiny.Node) int {
				return cmp.Compare(x.Key()^tiny.Key(target), y.Key()^tiny.Key(target))
			})
			net.answers[[2]tiny.Key{k, tiny.Key(target)}] = a[:min(benchK, len(a))]
		}
	}
	return net
}

func (net *benchNetwork) table(n tiny.Node) []tiny.Node {
	var buckets [9][]tiny.Node
	for _, m := range net.nodes {
		if m.Key() == n.Key() {
			continue
		}
		cpl := bits.LeadingZeros8(uint8(m.Key() ^ n.Key()))
		if len(buckets[cpl]) < benchK {
			buckets[cpl] = append(buckets[cpl], m)
		}
	}
	return slices.Concat(buckets[:]...)
}

func (net *benchNetwork) GetClosestNodes(_ context.Context, to tiny.Node, target tiny.Key, _ time.Time) ([]tiny.Node, error) {
	a, ok := net.answers[[2]tiny.Key{to.Key(), target}]
	if !ok {
		return nil, errBenchUnknownNode
	}
	return a, nil
}

func (net *benchNetwork) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	closer, err := net.GetClosestNodes(ctx, to, req.TargetKey, deadline)
	if err != nil {
		return tiny.Message{}, err
	}
	return tiny.Message{TargetKey: req.TargetKey, Closer: closer}, nil
}

func (net *benchNetwork) coordinator(b *testing.B, mp metric.MeterProvider, tp trace.TracerProvider) *Coordinator[tiny.Key, tiny.Node, tiny.Message] {
	b.Helper()
	rt, err := triert.New(net.self, nil)
	if err != nil {
		b.Fatalf("routing table: %v", err)
	}
	for _, nd := range net.tables[net.self.Key()] {
		rt.AddNode(nd)
	}

	logger := slog.New(slog.DiscardHandler)
	cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
	cfg.Logger = logger
	cfg.Query.Logger = logger
	cfg.Routing.Logger = logger
	cfg.Publish.Logger = logger
	cfg.Network.Logger = logger
	cfg.MeterProvider = mp
	cfg.TracerProvider = tp

	c, err := NewCoordinator(net.self, coordt.Router[tiny.Key, tiny.Node, tiny.Message](net), rt, cfg)
	if err != nil {
		b.Fatalf("new coordinator: %v", err)
	}
	b.Cleanup(func() { _ = c.Close() })
	if err := c.Start(); err != nil {
		b.Fatalf("start coordinator: %v", err)
	}
	return c
}

// benchTelemetry holds the providers a benchmark coordinator records telemetry through and
// reads the number of passes its event loop has made.
type benchTelemetry struct {
	meter  metric.MeterProvider
	tracer trace.TracerProvider
	count  func(b *testing.B) int64
}

func benchPassCounter(b *testing.B, kind string) benchTelemetry {
	switch kind {
	case "noop":
		passes := new(atomic.Int64)
		return benchTelemetry{
			meter:  passMeterProvider{passes: passes},
			tracer: tracenoop.NewTracerProvider(),
			count:  func(*testing.B) int64 { return passes.Load() },
		}
	case "recording":
		reader := sdkmetric.NewManualReader()
		return benchTelemetry{
			meter:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
			tracer: sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample())),
			count: func(b *testing.B) int64 {
				var rm metricdata.ResourceMetrics
				if err := reader.Collect(context.Background(), &rm); err != nil {
					b.Fatalf("collect metrics: %v", err)
				}
				for _, sm := range rm.ScopeMetrics {
					for _, m := range sm.Metrics {
						if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "coordinator_event_loop_passes" {
							var total int64
							for _, dp := range sum.DataPoints {
								total += dp.Value
							}
							return total
						}
					}
				}
				return 0
			},
		}
	default:
		b.Fatalf("unknown telemetry kind %q", kind)
		return benchTelemetry{}
	}
}

// passMeterProvider is a noop meter provider except for the event loop pass counter, which it
// counts so that a benchmark with telemetry off can still report passes.
type passMeterProvider struct {
	metricnoop.MeterProvider
	passes *atomic.Int64
}

func (p passMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return passMeter{passes: p.passes}
}

type passMeter struct {
	metricnoop.Meter
	passes *atomic.Int64
}

func (m passMeter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if name == "coordinator_event_loop_passes" {
		return passCounter{passes: m.passes}, nil
	}
	return m.Meter.Int64Counter(name, opts...)
}

type passCounter struct {
	metricnoop.Int64Counter
	passes *atomic.Int64
}

func (c passCounter) Add(_ context.Context, incr int64, _ ...metric.AddOption) {
	c.passes.Add(incr)
}
