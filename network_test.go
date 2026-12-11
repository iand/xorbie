package xorbie

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/kadtest"
	"github.com/iand/xorbie/internal/tiny"
)

// TestNetworkDispatcherDropsRequestsBeyondNodeCapacity checks that requests to a node that
// has used up its capacity are refused and reported back as failures, rather than made to
// wait for the node, which would stop the event loop that is the only thing able to drain
// the handler.
func TestNetworkDispatcherDropsRequestsBeyondNodeCapacity(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(2)
	require.NoError(t, err)

	cfg := DefaultNetworkConfig()
	cfg.NodeCapacity = 1

	// the router never answers, so the first request holds the peer's only slot for the
	// rest of the test
	b, err := NewNetworkDispatcher(&silentRouter{}, cfg)
	require.NoError(t, err)
	t.Cleanup(b.Close)

	var mu sync.Mutex
	var failures []*EventGetCloserNodesFailure[tiny.Key, tiny.Node]

	notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {
		mu.Lock()
		defer mu.Unlock()
		if fev, ok := ev.(*EventGetCloserNodesFailure[tiny.Key, tiny.Node]); ok {
			failures = append(failures, fev)
		}
	})

	for range 3 {
		b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "test",
			To:         nodes[1].NodeID,
			Target:     nodes[1].NodeID.Key(),
			Notify:     notify,
		})
	}

	mu.Lock()
	defer mu.Unlock()

	require.Len(t, failures, 2)
	for _, fev := range failures {
		require.ErrorIs(t, fev.Err, ErrRequestDropped)
		require.Equal(t, nodes[1].NodeID, fev.To)
	}
}

// stringCountingNode is a tiny node that counts the calls made to its String method.
type stringCountingNode struct {
	tiny.Node
	calls *atomic.Int64
}

func (n stringCountingNode) String() string {
	n.calls.Add(1)
	return n.Node.String()
}

// nilRouter answers every request immediately with no closer nodes.
type nilRouter[N kad.NodeID[tiny.Key]] struct{}

func (nilRouter[N]) SendMessage(ctx context.Context, to N, req coordt.NoMessage[tiny.Key, N], deadline time.Time) (coordt.NoMessage[tiny.Key, N], error) {
	return req, nil
}

func (nilRouter[N]) GetClosestNodes(ctx context.Context, to N, target tiny.Key, deadline time.Time) ([]N, error) {
	return nil, nil
}

// TestNetworkDispatcherFindsHandlersWithoutFormattingIDs checks that the dispatcher finds a
// node's handler by the node's key, without formatting the node's id, and that repeated
// requests to one node share a handler.
func TestNetworkDispatcherFindsHandlersWithoutFormattingIDs(t *testing.T) {
	ctx := kadtest.CtxShort(t)
	calls := new(atomic.Int64)
	a := stringCountingNode{Node: tiny.NewNode(1), calls: calls}
	b := stringCountingNode{Node: tiny.NewNode(2), calls: calls}

	cfg := DefaultNetworkConfig()
	cfg.Logger = slog.New(slog.DiscardHandler)
	d, err := NewNetworkDispatcher(nilRouter[stringCountingNode]{}, cfg)
	require.NoError(t, err)
	t.Cleanup(d.Close)

	for _, to := range []stringCountingNode{a, a, b} {
		d.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, stringCountingNode]{
			ActivityID: "test",
			To:         to,
			Target:     to.Key(),
		})
	}

	require.Equal(t, int64(0), calls.Load(), "String calls while dispatching")
	require.Equal(t, 2, d.handlerCount())
}

// closerRouter answers every request immediately with the same closer nodes.
type closerRouter struct {
	closer []tiny.Node
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*closerRouter)(nil)

func (r *closerRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	return tiny.Message{Closer: r.closer}, nil
}

func (r *closerRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	return r.closer, nil
}

// TestNodeHandlerRejectsTooManyCloserNodes checks that a response holding more closer nodes
// than the configured limit is reported as a failed request, and one at the limit succeeds.
func TestNodeHandlerRejectsTooManyCloserNodes(t *testing.T) {
	to := tiny.NewNode(1)
	closer := func(n int) []tiny.Node {
		nodes := make([]tiny.Node, n)
		for i := range n {
			nodes[i] = tiny.NewNode(tiny.Key(i + 2))
		}
		return nodes
	}

	testCases := []struct {
		name     string
		closer   int
		send     bool
		wantType BehaviourEvent
	}{
		{
			name:     "get closer nodes at limit",
			closer:   3,
			wantType: &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{},
		},
		{
			name:     "get closer nodes over limit",
			closer:   4,
			wantType: &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{},
		},
		{
			name:     "send message at limit",
			closer:   3,
			send:     true,
			wantType: &EventSendMessageSuccess[tiny.Key, tiny.Node, tiny.Message]{},
		},
		{
			name:     "send message over limit",
			closer:   4,
			send:     true,
			wantType: &EventSendMessageFailure[tiny.Key, tiny.Node, tiny.Message]{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			cfg := DefaultNetworkConfig()
			cfg.Logger = slog.New(slog.DiscardHandler)
			cfg.MaxCloserNodes = 3

			h := NewNodeHandler(to, &closerRouter{closer: closer(tc.closer)}, newSlots(cfg.Capacity), cfg, nil)
			t.Cleanup(h.Close)

			got := make(chan BehaviourEvent, 1)
			notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {
				got <- ev
			})

			var req NodeHandlerRequest = &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
				ActivityID: "test",
				To:         to,
				Target:     to.Key(),
				Notify:     notify,
			}
			if tc.send {
				req = &EventOutboundSendMessage[tiny.Key, tiny.Node, tiny.Message]{
					ActivityID: "test",
					To:         to,
					Message:    tiny.Message{TargetKey: to.Key()},
					Notify:     notify,
				}
			}
			require.True(t, h.Notify(ctx, req))

			ev := kadtest.ReadItem(t, ctx, got)
			require.IsType(t, tc.wantType, ev)

			switch ev := ev.(type) {
			case *EventGetCloserNodesFailure[tiny.Key, tiny.Node]:
				require.ErrorIs(t, ev.Err, ErrTooManyCloserNodes)
			case *EventSendMessageFailure[tiny.Key, tiny.Node, tiny.Message]:
				require.ErrorIs(t, ev.Err, ErrTooManyCloserNodes)
			}
		})
	}
}

// promptRouter answers every request immediately.
type promptRouter struct{}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*promptRouter)(nil)

func (r *promptRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	return tiny.Message{}, nil
}

func (r *promptRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	return nil, nil
}

// handlerFor returns the node handler the dispatcher holds for a node, or nil if it holds none.
func (b *NetworkDispatcher[K, N, M]) handlerFor(to N) *NodeHandler[K, N, M] {
	b.nodeHandlersMu.Lock()
	defer b.nodeHandlersMu.Unlock()
	return b.nodeHandlers[handlerKey(to)]
}

// TestNetworkDispatcherEvictsIdleNodeHandlers checks that an unused node handler is removed
// once it has been idle for the configured timeout, and that its goroutine exits.
func TestNetworkDispatcherEvictsIdleNodeHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		cfg := DefaultNetworkConfig()

		b, err := NewNetworkDispatcher(&promptRouter{}, cfg)
		require.NoError(t, err)
		t.Cleanup(b.Close)

		notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {})

		peers := nodes[1:]
		for _, n := range peers {
			b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
				ActivityID: "test",
				To:         n.NodeID,
				Target:     n.NodeID.Key(),
				Notify:     notify,
			})
		}

		synctest.Wait()
		require.Equal(t, len(peers), b.handlerCount())

		// hold one handler so its goroutine can be checked after it has been evicted
		nh := b.handlerFor(peers[0].NodeID)
		require.NotNil(t, nh)

		time.Sleep(cfg.IdleTimeout + time.Second)
		synctest.Wait()

		require.Zero(t, b.handlerCount())

		select {
		case <-nh.done:
		default:
			t.Fatal("node handler goroutine did not exit")
		}
	})
}

// blockingRouter holds every request until release is closed.
type blockingRouter struct {
	release chan struct{}
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*blockingRouter)(nil)

func (r *blockingRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	<-r.release
	return tiny.Message{}, nil
}

func (r *blockingRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	<-r.release
	return nil, nil
}

// slowExitRouter holds every request until its context ends, then takes a second more to
// return, and records that a request has returned.
type slowExitRouter struct {
	entered  chan struct{}
	returned atomic.Bool
}

var _ coordt.Router[tiny.Key, tiny.Node, tiny.Message] = (*slowExitRouter)(nil)

func newSlowExitRouter() *slowExitRouter {
	return &slowExitRouter{entered: make(chan struct{}, 1)}
}

func (r *slowExitRouter) wait(ctx context.Context) error {
	select {
	case r.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	time.Sleep(time.Second)
	r.returned.Store(true)
	return ctx.Err()
}

func (r *slowExitRouter) SendMessage(ctx context.Context, to tiny.Node, req tiny.Message, deadline time.Time) (tiny.Message, error) {
	return tiny.Message{}, r.wait(ctx)
}

func (r *slowExitRouter) GetClosestNodes(ctx context.Context, to tiny.Node, target tiny.Key, deadline time.Time) ([]tiny.Node, error) {
	return nil, r.wait(ctx)
}

// TestNetworkDispatcherCloseWaitsForHandlers checks that Close ends a request that is part way
// through being sent and returns only once its node handler has exited.
func TestNetworkDispatcherCloseWaitsForHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		rtr := newSlowExitRouter()
		b, err := NewNetworkDispatcher(rtr, DefaultNetworkConfig())
		require.NoError(t, err)

		// the request's own context stays live, so only Close can end the send
		b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "test",
			To:         nodes[1].NodeID,
			Target:     nodes[1].NodeID.Key(),
			Notify:     NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {}),
		})
		<-rtr.entered

		b.Close()

		require.True(t, rtr.returned.Load(), "Close returned while a node handler was still in the router")
	})
}

// TestNetworkDispatcherNotifyAfterClose checks that a request given to a closed dispatcher is
// reported back as dropped and does not start a node handler.
func TestNetworkDispatcherNotifyAfterClose(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(2)
	require.NoError(t, err)

	b, err := NewNetworkDispatcher(&promptRouter{}, DefaultNetworkConfig())
	require.NoError(t, err)
	b.Close()

	var failures []*EventGetCloserNodesFailure[tiny.Key, tiny.Node]
	b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
		ActivityID: "test",
		To:         nodes[1].NodeID,
		Target:     nodes[1].NodeID.Key(),
		Notify: NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {
			if fev, ok := ev.(*EventGetCloserNodesFailure[tiny.Key, tiny.Node]); ok {
				failures = append(failures, fev)
			}
		}),
	})

	require.Zero(t, b.handlerCount())
	require.Len(t, failures, 1)
	require.ErrorIs(t, failures[0].Err, ErrRequestDropped)
}

// TestNetworkDispatcherKeepsBusyNodeHandlers checks that a node handler with a request still
// in flight survives its idle timeout, and is evicted only once that request has completed.
func TestNetworkDispatcherKeepsBusyNodeHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		cfg := DefaultNetworkConfig()

		rtr := &blockingRouter{release: make(chan struct{})}
		b, err := NewNetworkDispatcher(rtr, cfg)
		require.NoError(t, err)
		t.Cleanup(b.Close)

		notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {})

		b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "test",
			To:         nodes[1].NodeID,
			Target:     nodes[1].NodeID.Key(),
			Notify:     notify,
		})

		synctest.Wait()
		require.Equal(t, 1, b.handlerCount())

		time.Sleep(cfg.IdleTimeout + time.Second)
		synctest.Wait()
		require.Equal(t, 1, b.handlerCount(), "handler with a request in flight was evicted")

		close(rtr.release)
		synctest.Wait()

		time.Sleep(cfg.IdleTimeout + time.Second)
		synctest.Wait()
		require.Zero(t, b.handlerCount(), "handler was not evicted after its request completed")
	})
}

// TestEvictIdleRefusesBusyHandler checks that evictIdle declines a handler holding a
// request, the case that arises when one is accepted between the idle timer firing and the
// eviction taking the handler map lock.
func TestEvictIdleRefusesBusyHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(2)
		require.NoError(t, err)

		rtr := &blockingRouter{release: make(chan struct{})}
		b, err := NewNetworkDispatcher(rtr, DefaultNetworkConfig())
		require.NoError(t, err)
		t.Cleanup(b.Close)

		notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {})

		b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "test",
			To:         nodes[1].NodeID,
			Target:     nodes[1].NodeID.Key(),
			Notify:     notify,
		})
		synctest.Wait()

		nh := b.handlerFor(nodes[1].NodeID)
		require.NotNil(t, nh)

		require.False(t, b.evictIdle(nh), "a handler with a request outstanding was evicted")
		require.Equal(t, 1, b.handlerCount())

		close(rtr.release)
		synctest.Wait()

		require.True(t, b.evictIdle(nh), "a handler with nothing outstanding was not evicted")
		require.Zero(t, b.handlerCount())
	})
}

// TestNetworkDispatcherReportsInFlightRequests checks that the number of requests the
// dispatcher is carrying and the number of node handlers it holds are reported through the
// meter it was given.
func TestNetworkDispatcherReportsInFlightRequests(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(3)
	require.NoError(t, err)

	reader := sdkmetric.NewManualReader()

	cfg := DefaultNetworkConfig()
	cfg.Meter = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")

	// the router never answers, so every request stays in flight for the whole test
	rtr := &blockingRouter{release: make(chan struct{})}
	b, err := NewNetworkDispatcher(rtr, cfg)
	require.NoError(t, err)
	t.Cleanup(b.Close)

	notify := NotifyFunc[BehaviourEvent](func(ctx context.Context, ev BehaviourEvent) {})

	peers := nodes[1:]
	for _, n := range peers {
		b.Notify(ctx, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{
			ActivityID: "test",
			To:         n.NodeID,
			Target:     n.NodeID.Key(),
			Notify:     notify,
		})
	}

	sums := collectSums(t, reader)
	require.Equal(t, float64(len(peers)), sums["network_requests_in_flight"])
	require.Equal(t, float64(len(peers)), sums["network_node_handlers"])

	close(rtr.release)
}
