package xorbie

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/kadtest"
	"github.com/iand/xorbie/internal/tiny"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/routing"
)

// idleBootstrap returns a bootstrap state machine that is always idle
func idleBootstrap() *RecordingSM[routing.BootstrapEvent, routing.BootstrapState] {
	return NewRecordingSM[routing.BootstrapEvent, routing.BootstrapState](&routing.StateBootstrapIdle{})
}

// idleInclude returns an include state machine that is always idle
func idleInclude() *RecordingSM[routing.IncludeEvent, routing.IncludeState] {
	return NewRecordingSM[routing.IncludeEvent, routing.IncludeState](&routing.StateIncludeIdle{})
}

// idleProbe returns a probe state machine that is always idle
func idleProbe() *RecordingSM[routing.ProbeEvent, routing.ProbeState] {
	return NewRecordingSM[routing.ProbeEvent, routing.ProbeState](&routing.StateProbeIdle{})
}

// idleExplore returns an explore state machine that is always idle
func idleExplore() *RecordingSM[routing.ExploreEvent, routing.ExploreState] {
	return NewRecordingSM[routing.ExploreEvent, routing.ExploreState](&routing.StateExploreIdle{})
}

func TestRoutingConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()

		require.NoError(t, cfg.Validate())
	})

	t.Run("logger not nil", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.Logger = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("tracer not nil", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.Tracer = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("meter is not nil", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.Meter = nil
		require.Error(t, cfg.Validate())
	})

	t.Run("bootstrap timeout positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.BootstrapTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.BootstrapTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("bootstrap request concurrency positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.BootstrapRequestConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.BootstrapRequestConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("bootstrap request timeout positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.BootstrapRequestTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.BootstrapRequestTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("connectivity check timeout positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.ConnectivityCheckTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.ConnectivityCheckTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("probe request concurrency positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()

		cfg.ProbeRequestConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.ProbeRequestConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("probe check interval positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.ProbeCheckInterval = 0
		require.Error(t, cfg.Validate())
		cfg.ProbeCheckInterval = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("include request concurrency positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()

		cfg.IncludeRequestConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.IncludeRequestConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("include queue capacity positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()

		cfg.IncludeQueueCapacity = 0
		require.Error(t, cfg.Validate())
		cfg.IncludeQueueCapacity = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore timeout positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore request concurrency positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreRequestConcurrency = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreRequestConcurrency = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore request timeout positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreRequestTimeout = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreRequestTimeout = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore maximum cpl positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreMaximumCpl = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreMaximumCpl = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore maximum 15 or less", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreMaximumCpl = 16
		require.Error(t, cfg.Validate())
	})

	t.Run("explore interval positive", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreInterval = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreInterval = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore interval multiplier at least 1", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreIntervalMultiplier = 0
		require.Error(t, cfg.Validate())
		cfg.ExploreIntervalMultiplier = 0.9
		require.Error(t, cfg.Validate())
		cfg.ExploreIntervalMultiplier = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore interval between 0 and 0.05", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true
		cfg.ExploreCplFunc = tiny.NodeWithCpl

		cfg.ExploreIntervalJitter = 0.1
		require.Error(t, cfg.Validate())
		cfg.ExploreIntervalJitter = 0.05001
		require.Error(t, cfg.Validate())
		cfg.ExploreIntervalJitter = -0.1
		require.Error(t, cfg.Validate())
	})

	t.Run("explore fields unchecked when explore disabled", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()

		// with the explore disabled the explore fields are not enforced
		cfg.ExploreTimeout = 0
		cfg.ExploreMaximumCpl = 0
		require.NoError(t, cfg.Validate())
	})

	t.Run("explore requires cpl function when enabled", func(t *testing.T) {
		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		cfg.EnableExplore = true

		require.Error(t, cfg.Validate())
	})
}

func TestRoutingStartBootstrapSendsEvent(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to bootstrap
	bootstrap := NewRecordingSM[routing.BootstrapEvent, routing.BootstrapState](&routing.StateBootstrapIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, bootstrap, idleInclude(), idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	ev := &EventStartBootstrap[tiny.Key, tiny.Node]{
		SeedNodes: []tiny.Node{nodes[1].NodeID},
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// the event that should be passed to the bootstrap state machine
	expected := &routing.EventBootstrapStart[tiny.Key, tiny.Node]{
		KnownClosestNodes: ev.SeedNodes,
	}
	require.Equal(t, expected, bootstrap.first())
}

// TestRoutingBootstrapRequestConcurrency asserts that a bootstrap with more
// seeds than its request concurrency dispatches up to that concurrency, rather
// than one request at a time.
//
// The behaviour is driven exactly as [Coordinator.eventLoop] drives it, which
// is the point: the bootstrap state machine is willing to dispatch three
// requests, but it only gets the chance if the behaviour keeps signalling that
// it is ready.
func TestRoutingBootstrapRequestConcurrency(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(6)
	require.NoError(t, err)

	self := nodes[0].NodeID

	bcfg := routing.DefaultBootstrapConfig()
	bcfg.RequestConcurrency = 3

	bootstrap, err := routing.NewBootstrap(self, nodes[0].RoutingTable, nil, bcfg)
	require.NoError(t, err)

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, bootstrap, idleInclude(), idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	routingBehaviour.Notify(ctx, &EventStartBootstrap[tiny.Key, tiny.Node]{
		SeedNodes: []tiny.Node{
			nodes[1].NodeID,
			nodes[2].NodeID,
			nodes[3].NodeID,
			nodes[4].NodeID,
			nodes[5].NodeID,
		},
	})

	evs := PerformWhileReady(t, ctx, routingBehaviour)

	var requested []tiny.Node
	for _, ev := range evs {
		if oev, ok := ev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node]); ok && oev.ActivityID == routing.BootstrapActivityID {
			requested = append(requested, oev.To)
		}
	}

	require.Len(t, requested, bcfg.RequestConcurrency, "expected one outbound request per unit of request concurrency, got requests to %v", requested)
}

func TestRoutingBootstrapGetClosestNodesSuccess(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to bootstrap
	bootstrap := NewRecordingSM[routing.BootstrapEvent, routing.BootstrapState](&routing.StateBootstrapIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, bootstrap, idleInclude(), idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	ev := &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  routing.BootstrapActivityID,
		To:          nodes[1].NodeID,
		Target:      nodes[0].NodeID.Key(),
		CloserNodes: []tiny.Node{nodes[2].NodeID},
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// bootstrap should receive message response event
	require.IsType(t, &routing.EventBootstrapFindCloserResponse[tiny.Key, tiny.Node]{}, bootstrap.first())

	rev := bootstrap.first().(*routing.EventBootstrapFindCloserResponse[tiny.Key, tiny.Node])
	require.True(t, nodes[1].NodeID.Equal(rev.NodeID))
	require.Equal(t, ev.CloserNodes, rev.CloserNodes)
}

func TestRoutingBootstrapGetClosestNodesFailure(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to bootstrap
	bootstrap := NewRecordingSM[routing.BootstrapEvent, routing.BootstrapState](&routing.StateBootstrapIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, bootstrap, idleInclude(), idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	failure := errors.New("failed")
	ev := &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
		ActivityID: routing.BootstrapActivityID,
		To:         nodes[1].NodeID,
		Target:     nodes[0].NodeID.Key(),
		Err:        failure,
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// bootstrap should receive message response event
	require.IsType(t, &routing.EventBootstrapFindCloserFailure[tiny.Key, tiny.Node]{}, bootstrap.first())

	rev := bootstrap.first().(*routing.EventBootstrapFindCloserFailure[tiny.Key, tiny.Node])
	require.Equal(t, nodes[1].NodeID, rev.NodeID)
	require.Equal(t, failure, rev.Error)
}

func TestRoutingAddNodeInfoSendsEvent(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to include
	include := NewRecordingSM[routing.IncludeEvent, routing.IncludeState](&routing.StateIncludeIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	ev := &EventAddNodes[tiny.Key, tiny.Node]{
		NodeIDs: []tiny.Node{nodes[2].NodeID},
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// the event that should be passed to the include state machine
	expected := &routing.EventIncludeAddCandidate[tiny.Key, tiny.Node]{
		NodeID: nodes[2].NodeID,
	}
	require.Equal(t, expected, include.first())
}

// TestRoutingAddNodesBatch checks that one Perform passes every node of an [EventAddNodes]
// to include as a candidate, in order and without the self node.
func TestRoutingAddNodesBatch(t *testing.T) {
	_, nodes, err := linearTopology(5)
	require.NoError(t, err)

	self := nodes[0].NodeID

	testCases := []struct {
		name  string
		batch []tiny.Node
		want  []tiny.Node
	}{
		{
			name:  "empty",
			batch: []tiny.Node{},
			want:  nil,
		},
		{
			name:  "single",
			batch: []tiny.Node{nodes[2].NodeID},
			want:  []tiny.Node{nodes[2].NodeID},
		},
		{
			name:  "several in order",
			batch: []tiny.Node{nodes[4].NodeID, nodes[2].NodeID, nodes[3].NodeID},
			want:  []tiny.Node{nodes[4].NodeID, nodes[2].NodeID, nodes[3].NodeID},
		},
		{
			name:  "self skipped",
			batch: []tiny.Node{nodes[2].NodeID, self, nodes[3].NodeID},
			want:  []tiny.Node{nodes[2].NodeID, nodes[3].NodeID},
		},
		{
			name:  "only self",
			batch: []tiny.Node{self},
			want:  nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			include := NewRecordingSM[routing.IncludeEvent, routing.IncludeState](&routing.StateIncludeIdle{})
			cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
			b, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, idleProbe(), idleExplore(), cfg)
			require.NoError(t, err)

			b.Notify(ctx, &EventAddNodes[tiny.Key, tiny.Node]{NodeIDs: tc.batch})
			b.Perform(ctx)

			var got []tiny.Node
			for _, ev := range include.Received {
				if add, ok := ev.(*routing.EventIncludeAddCandidate[tiny.Key, tiny.Node]); ok {
					got = append(got, add.NodeID)
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// TestRoutingNotifyConnectivitySkipsSelf checks that an [EventNotifyConnectivity] for the self
// node reaches neither include nor probe, while one for another node reaches both.
func TestRoutingNotifyConnectivitySkipsSelf(t *testing.T) {
	_, nodes, err := linearTopology(3)
	require.NoError(t, err)

	self := nodes[0].NodeID

	testCases := []struct {
		name string
		node tiny.Node
		want bool
	}{
		{name: "self", node: self, want: false},
		{name: "other", node: nodes[2].NodeID, want: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := kadtest.CtxShort(t)

			include := idleInclude()
			probe := idleProbe()
			b, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, probe, idleExplore(), DefaultRoutingConfig[tiny.Key, tiny.Node]())
			require.NoError(t, err)

			b.Notify(ctx, &EventNotifyConnectivity[tiny.Key, tiny.Node]{NodeID: tc.node})
			b.Perform(ctx)

			var included, probed bool
			for _, ev := range include.Received {
				if add, ok := ev.(*routing.EventIncludeAddCandidate[tiny.Key, tiny.Node]); ok && add.NodeID == tc.node {
					included = true
				}
			}
			for _, ev := range probe.Received {
				if n, ok := ev.(*routing.EventProbeNotifyConnectivity[tiny.Key, tiny.Node]); ok && n.NodeID == tc.node {
					probed = true
				}
			}
			require.Equal(t, tc.want, included, "include candidate")
			require.Equal(t, tc.want, probed, "probe notification")
		})
	}
}

// TestRoutingInboundSpanRecordsNodeID checks that the routing behaviour still labels its inbound
// span with the node id when the span is recording.
func TestRoutingInboundSpanRecordsNodeID(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(3)
	require.NoError(t, err)

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.Tracer = tp.Tracer("")
	b, err := ComposeRoutingBehaviour(nodes[0].NodeID, idleBootstrap(), idleInclude(), idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	other := nodes[2].NodeID
	b.Notify(ctx, &EventNotifyConnectivity[tiny.Key, tiny.Node]{NodeID: other})
	b.Perform(ctx)

	var found bool
	for _, s := range recorder.Ended() {
		if s.Name() != "RoutingBehaviour.performNextInbound" {
			continue
		}
		for _, kv := range s.Attributes() {
			if kv == attribute.String("nodeid", other.String()) {
				found = true
			}
		}
	}
	require.True(t, found, "performNextInbound span has no nodeid attribute for %s", other)
}

// TestRoutingAddNodesStartsEveryCheck checks that when one [EventAddNodes] lets include start
// several connectivity checks, the behaviour emits a request for each of them.
func TestRoutingAddNodesStartsEveryCheck(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(5)
	require.NoError(t, err)

	self := nodes[0].NodeID
	rt := nodes[0].RoutingTable

	batch := []tiny.Node{nodes[2].NodeID, nodes[3].NodeID, nodes[4].NodeID}
	for _, n := range batch {
		_, intable := rt.GetNode(n.Key())
		require.False(t, intable, "node %v already in routing table", n)
	}

	icfg := routing.DefaultIncludeConfig()
	icfg.Concurrency = 3
	include, err := routing.NewInclude(rt, icfg)
	require.NoError(t, err)

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	b, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	b.Notify(ctx, &EventAddNodes[tiny.Key, tiny.Node]{NodeIDs: batch})

	var checked []tiny.Node
	for _, ev := range PerformWhileReady(t, ctx, b) {
		if oev, ok := ev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node]); ok {
			require.Equal(t, routing.IncludeActivityID, oev.ActivityID)
			checked = append(checked, oev.To)
		}
	}
	require.Equal(t, batch, checked)
}

func TestRoutingIncludeGetClosestNodesSuccess(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to include
	include := NewRecordingSM[routing.IncludeEvent, routing.IncludeState](&routing.StateIncludeIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	ev := &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  coordt.ActivityID("include"),
		To:          nodes[1].NodeID,
		Target:      nodes[0].NodeID.Key(),
		CloserNodes: []tiny.Node{nodes[2].NodeID},
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// include should receive message response event
	require.IsType(t, &routing.EventIncludeConnectivityCheckSuccess[tiny.Key, tiny.Node]{}, include.first())

	rev := include.first().(*routing.EventIncludeConnectivityCheckSuccess[tiny.Key, tiny.Node])
	require.Equal(t, nodes[1].NodeID, rev.NodeID)
}

func TestRoutingIncludeGetClosestNodesFailure(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to include
	include := NewRecordingSM[routing.IncludeEvent, routing.IncludeState](&routing.StateIncludeIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, idleProbe(), idleExplore(), cfg)
	require.NoError(t, err)

	failure := errors.New("failed")
	ev := &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
		ActivityID: coordt.ActivityID("include"),
		To:         nodes[1].NodeID,
		Target:     nodes[0].NodeID.Key(),
		Err:        failure,
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// include should receive message response event
	require.IsType(t, &routing.EventIncludeConnectivityCheckFailure[tiny.Key, tiny.Node]{}, include.first())

	rev := include.first().(*routing.EventIncludeConnectivityCheckFailure[tiny.Key, tiny.Node])
	require.Equal(t, nodes[1].NodeID, rev.NodeID)
	require.Equal(t, failure, rev.Error)
}

func TestRoutingIncludedNodeAddToProbeList(t *testing.T) {
	// the test advances time to reach the probe check interval, so it runs in a
	// bubble where time.Sleep costs nothing
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		self := nodes[0].NodeID
		rt := nodes[0].RoutingTable

		includeCfg := routing.DefaultIncludeConfig()
		include, err := routing.NewInclude(rt, includeCfg)
		require.NoError(t, err)

		probeCfg := routing.DefaultProbeConfig()
		probeCfg.CheckInterval = 5 * time.Minute
		probe, err := routing.NewProbe(rt, probeCfg)
		require.NoError(t, err)

		cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
		routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), include, probe, idleExplore(), cfg)
		require.NoError(t, err)

		// a new node to be included
		candidate := nodes[len(nodes)-1].NodeID

		// the routing table should not contain the node yet
		_, intable := rt.GetNode(candidate.Key())
		require.False(t, intable)

		// notify that there is a new node to be included
		routingBehaviour.Notify(ctx, &EventAddNodes[tiny.Key, tiny.Node]{
			NodeIDs: []tiny.Node{candidate},
		})

		// collect the result of the notify
		dev, ok := routingBehaviour.Perform(ctx)
		require.True(t, ok)

		// include should be asking to send a message to the node
		require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, dev)

		oev := dev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])

		// advance time a little
		time.Sleep(time.Second)

		// notify a successful response back (best to use the notify included in the event even though it will be the behaviour's Notify method)
		oev.Notify.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
			ActivityID:  oev.ActivityID,
			To:          oev.To,
			Target:      oev.Target,
			CloserNodes: []tiny.Node{nodes[1].NodeID}, // must include one for include check to pass
		})
		dev, ok = routingBehaviour.Perform(ctx)

		// the routing table should now contain the node
		_, intable = rt.GetNode(candidate.Key())
		require.True(t, intable)

		// routing update event should be emitted from the include state machine
		require.True(t, ok)
		require.IsType(t, &EventRoutingUpdated[tiny.Key, tiny.Node]{}, dev)

		// drain any pending work
		DrainBehaviour(t, ctx, routingBehaviour)

		// advance time past the probe check interval
		time.Sleep(probeCfg.CheckInterval)

		// probe should be sent for the node
		dev, ok = routingBehaviour.Perform(ctx)
		require.True(t, ok)
		require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, dev)

		// confirm that the message is for the correct node
		oev = dev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
		require.Equal(t, coordt.ActivityID("probe"), oev.ActivityID)
		require.Equal(t, candidate, oev.To)
	})
}

func TestRoutingExploreSendsEvent(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID
	rt := nodes[0].RoutingTable

	exploreCfg := routing.DefaultExploreConfig()

	// a cpl must fall inside the key, and a tiny key is 8 bits wide
	maxCpl := tiny.Key(0).BitLen() - 1

	// make sure the explore starts as soon as the explore state machine is polled
	schedule := routing.NewNoWaitExploreSchedule(maxCpl)

	explore, err := routing.NewExplore(self, rt, tiny.NodeWithCpl, schedule, exploreCfg)
	require.NoError(t, err)

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), idleInclude(), idleProbe(), explore, cfg)
	require.NoError(t, err)

	routingBehaviour.Notify(ctx, &EventRoutingPoll{})

	// collect the result of the notify
	dev, ok := routingBehaviour.Perform(ctx)
	require.True(t, ok)

	// include should be asking to send a message to the node
	require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, dev)
	gcl := dev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])

	require.Equal(t, routing.ExploreActivityID, gcl.ActivityID)

	// the message should be looking for nodes closer to a key that occupies the maximum cpl
	require.Equal(t, maxCpl, self.Key().CommonPrefixLength(gcl.Target))
}

func TestRoutingExploreGetClosestNodesSuccess(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to explore
	explore := NewRecordingSM[routing.ExploreEvent, routing.ExploreState](&routing.StateExploreIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), idleInclude(), idleProbe(), explore, cfg)
	require.NoError(t, err)

	ev := &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
		ActivityID:  routing.ExploreActivityID,
		To:          nodes[1].NodeID,
		Target:      nodes[0].NodeID.Key(),
		CloserNodes: []tiny.Node{nodes[2].NodeID},
	}
	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// explore should receive message response event
	require.IsType(t, &routing.EventExploreFindCloserResponse[tiny.Key, tiny.Node]{}, explore.first())

	rev := explore.first().(*routing.EventExploreFindCloserResponse[tiny.Key, tiny.Node])
	require.True(t, nodes[1].NodeID.Equal(rev.NodeID))
	require.Equal(t, ev.CloserNodes, rev.CloserNodes)
}

func TestRoutingExploreGetClosestNodesFailure(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID

	// records the event passed to explore
	explore := NewRecordingSM[routing.ExploreEvent, routing.ExploreState](&routing.StateExploreIdle{})

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), idleInclude(), idleProbe(), explore, cfg)
	require.NoError(t, err)

	failure := errors.New("failed")
	ev := &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
		ActivityID: routing.ExploreActivityID,
		To:         nodes[1].NodeID,
		Target:     nodes[0].NodeID.Key(),
		Err:        failure,
	}

	routingBehaviour.Notify(ctx, ev)
	routingBehaviour.Perform(ctx)

	// bootstrap should receive message response event
	require.IsType(t, &routing.EventExploreFindCloserFailure[tiny.Key, tiny.Node]{}, explore.first())

	rev := explore.first().(*routing.EventExploreFindCloserFailure[tiny.Key, tiny.Node])
	require.Equal(t, nodes[1].NodeID, rev.NodeID)
	require.Equal(t, failure, rev.Error)
}

func TestNewRoutingBehaviourExploreDisabled(t *testing.T) {
	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID
	rt := nodes[0].RoutingTable

	// with no cpl function the explore is left off
	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	rb, err := NewRoutingBehaviour(self, rt, cfg)
	require.NoError(t, err)
	require.Nil(t, rb.explore)
}

func TestNewRoutingBehaviourExploreEnabled(t *testing.T) {
	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID
	rt := nodes[0].RoutingTable

	// enabling the explore with a cpl function turns it on
	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.EnableExplore = true
	cfg.ExploreCplFunc = tiny.NodeWithCpl
	rb, err := NewRoutingBehaviour(self, rt, cfg)
	require.NoError(t, err)
	require.NotNil(t, rb.explore)
}

func TestNewRoutingBehaviourExploreEnabledRequiresCplFn(t *testing.T) {
	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID
	rt := nodes[0].RoutingTable

	// enabling the explore without a cpl function is a configuration error
	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.EnableExplore = true
	_, err = NewRoutingBehaviour(self, rt, cfg)
	require.Error(t, err)
}

// TestRoutingProbeKeepsNodeWhenCheckDropped checks that a connectivity check the network
// behaviour had no capacity for leaves the node in the routing table.
func TestRoutingProbeKeepsNodeWhenCheckDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		self := nodes[0].NodeID
		rt := nodes[0].RoutingTable

		probeCfg := routing.DefaultProbeConfig()

		// the check has to fall due inside the test's own deadline
		probeCfg.CheckInterval = 2 * time.Second

		probe, err := routing.NewProbe(rt, probeCfg)
		require.NoError(t, err)

		routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), idleInclude(), probe, idleExplore(), DefaultRoutingConfig[tiny.Key, tiny.Node]())
		require.NoError(t, err)

		// the linear topology puts the second node in the first node's routing table
		checked := nodes[1].NodeID
		routingBehaviour.Notify(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{NodeID: checked})
		DrainBehaviour(t, ctx, routingBehaviour)

		// advance past the check interval so a connectivity check falls due
		time.Sleep(probeCfg.CheckInterval)

		dev, ok := routingBehaviour.Perform(ctx)
		require.True(t, ok)
		require.IsType(t, &EventOutboundGetCloserNodes[tiny.Key, tiny.Node]{}, dev)

		oev := dev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node])
		require.Equal(t, routing.ProbeActivityID, oev.ActivityID)
		require.Equal(t, checked, oev.To)

		oev.Notify.Notify(ctx, &EventGetCloserNodesFailure[tiny.Key, tiny.Node]{
			ActivityID: oev.ActivityID,
			To:         oev.To,
			Target:     oev.Target,
			Err:        ErrRequestDropped,
		})
		DrainBehaviour(t, ctx, routingBehaviour)

		_, found := rt.GetNode(checked.Key())
		require.True(t, found, "node was removed from the routing table")
	})
}

// onceExplore is an explore state machine that reports a state on its first advance and is
// idle from then on.
type onceExplore struct {
	state routing.ExploreState
	done  bool
}

func (o *onceExplore) Advance(ctx context.Context, now time.Time, ev routing.ExploreEvent) routing.ExploreState {
	if o.done {
		return &routing.StateExploreIdle{}
	}
	o.done = true
	return o.state
}

// TestRoutingBehaviourTracksExploreResults checks that the results of a completed explore
// reach the configured network size estimator.
func TestRoutingBehaviourTracksExploreResults(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	nse, err := netsize.New[tiny.Key, tiny.Node](nil)
	if err != nil {
		t.Fatalf("new estimator: %v", err)
	}

	explore := new(onceExplore)

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.NetworkSize = nse

	self := tiny.NewNode(tiny.Key(0b11111111))
	routingBehaviour, err := ComposeRoutingBehaviour(self, idleBootstrap(), idleInclude(), idleProbe(), explore, cfg)
	if err != nil {
		t.Fatalf("compose routing behaviour: %v", err)
	}

	// Each explore reports nodes at increasing distances from its own target, so that the ranks
	// the estimator files them under hold more than one distinct distance.
	explores := []struct {
		target    tiny.Key
		distances []uint8
	}{
		{target: tiny.Key(0b00000000), distances: []uint8{1, 2, 4}},
		{target: tiny.Key(0b10000000), distances: []uint8{3, 5, 9}},
		{target: tiny.Key(0b01000000), distances: []uint8{2, 6, 12}},
	}

	for _, ex := range explores {
		nodes := make([]tiny.Node, 0, len(ex.distances))
		for _, d := range ex.distances {
			nodes = append(nodes, tiny.NewNode(tiny.Key(uint8(ex.target)^d)))
		}

		explore.state = &routing.StateExploreQueryFinished[tiny.Key, tiny.Node]{
			Cpl:          1,
			Target:       ex.target,
			ClosestNodes: nodes,
		}
		explore.done = false

		routingBehaviour.Notify(ctx, &EventRoutingPoll{})
		routingBehaviour.Perform(ctx)
	}

	est, err := nse.Estimate(time.Now())
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}

	if want := 9; est.Samples != want {
		t.Errorf("got %d samples, want %d", est.Samples, want)
	}
}

// onceBootstrap is a bootstrap state machine that reports a state on its first advance and is
// idle from then on.
type onceBootstrap struct {
	state routing.BootstrapState
	done  bool
}

func (o *onceBootstrap) Advance(ctx context.Context, now time.Time, ev routing.BootstrapEvent) routing.BootstrapState {
	if o.done {
		return &routing.StateBootstrapIdle{}
	}
	o.done = true
	return o.state
}

// TestRoutingBehaviourTracksBootstrapResults checks that the results of a completed bootstrap
// reach the configured network size estimator.
func TestRoutingBehaviourTracksBootstrapResults(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	nse, err := netsize.New[tiny.Key, tiny.Node](nil)
	if err != nil {
		t.Fatalf("new estimator: %v", err)
	}

	bootstrap := new(onceBootstrap)

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.NetworkSize = nse

	self := tiny.NewNode(tiny.Key(0b11111111))
	routingBehaviour, err := ComposeRoutingBehaviour(self, bootstrap, idleInclude(), idleProbe(), idleExplore(), cfg)
	if err != nil {
		t.Fatalf("compose routing behaviour: %v", err)
	}

	bootstraps := []struct {
		target    tiny.Key
		distances []uint8
	}{
		{target: tiny.Key(0b00000000), distances: []uint8{1, 2, 4}},
		{target: tiny.Key(0b10000000), distances: []uint8{3, 5, 9}},
		{target: tiny.Key(0b01000000), distances: []uint8{2, 6, 12}},
	}

	for _, bs := range bootstraps {
		nodes := make([]tiny.Node, 0, len(bs.distances))
		for _, d := range bs.distances {
			nodes = append(nodes, tiny.NewNode(tiny.Key(uint8(bs.target)^d)))
		}

		bootstrap.state = &routing.StateBootstrapFinished[tiny.Key, tiny.Node]{
			Target:       bs.target,
			ClosestNodes: nodes,
		}
		bootstrap.done = false

		routingBehaviour.Notify(ctx, &EventRoutingPoll{})
		routingBehaviour.Perform(ctx)
	}

	est, err := nse.Estimate(time.Now())
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}

	if want := 9; est.Samples != want {
		t.Errorf("got %d samples, want %d", est.Samples, want)
	}
}

// scriptedSM is a state machine that reports first on its first advance and then on every
// later advance, recording the events it receives. It calls fill once, before its first advance
// returns, to stand in for events arriving from other goroutines during that advance.
type scriptedSM[E any, S any] struct {
	first    S
	then     S
	fill     func()
	advanced bool
	Received []E
}

func (s *scriptedSM[E, S]) Advance(ctx context.Context, now time.Time, ev E) S {
	s.Received = append(s.Received, ev)
	if s.advanced {
		return s.then
	}
	s.advanced = true
	if s.fill != nil {
		s.fill()
	}
	return s.first
}

// TestRoutingFollowUpsSurviveFullQueue checks that the follow-up one routing state machine
// produces for another reaches it while the behaviour's inbound queue is full.
func TestRoutingFollowUpsSurviveFullQueue(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	self := nodes[0].NodeID
	candidate := nodes[3].NodeID

	cfg := DefaultRoutingConfig[tiny.Key, tiny.Node]()
	cfg.QueueCapacity = 4

	var b *RoutingBehaviour[tiny.Key, tiny.Node]
	fill := func() {
		for range cfg.QueueCapacity {
			b.Notify(ctx, &EventRoutingPoll{})
		}
	}

	t.Run("included node reaches probe", func(t *testing.T) {
		include := &scriptedSM[routing.IncludeEvent, routing.IncludeState]{
			first: &routing.StateIncludeRoutingUpdated[tiny.Key, tiny.Node]{NodeID: candidate},
			then:  &routing.StateIncludeIdle{},
			fill:  fill,
		}
		probe := &scriptedSM[routing.ProbeEvent, routing.ProbeState]{
			first: &routing.StateProbeIdle{},
			then:  &routing.StateProbeIdle{},
		}
		b, err = ComposeRoutingBehaviour(self, idleBootstrap(), include, probe, idleExplore(), cfg)
		require.NoError(t, err)

		b.Notify(ctx, &EventAddNodes[tiny.Key, tiny.Node]{NodeIDs: []tiny.Node{candidate}})
		DrainBehaviour(t, ctx, b)

		require.Contains(t, probe.Received, routing.ProbeEvent(&routing.EventProbeAdd[tiny.Key, tiny.Node]{NodeID: candidate}))
	})

	t.Run("removed node reaches include", func(t *testing.T) {
		include := &scriptedSM[routing.IncludeEvent, routing.IncludeState]{
			first: &routing.StateIncludeIdle{},
			then:  &routing.StateIncludeIdle{},
		}
		probe := &scriptedSM[routing.ProbeEvent, routing.ProbeState]{
			first: &routing.StateProbeNodeFailure[tiny.Key, tiny.Node]{NodeID: candidate},
			then:  &routing.StateProbeIdle{},
			fill:  fill,
		}
		b, err = ComposeRoutingBehaviour(self, idleBootstrap(), include, probe, idleExplore(), cfg)
		require.NoError(t, err)

		b.Notify(ctx, &EventNotifyNonConnectivity[tiny.Key, tiny.Node]{NodeID: candidate})
		DrainBehaviour(t, ctx, b)

		require.Contains(t, include.Received, routing.IncludeEvent(&routing.EventIncludeAddCandidate[tiny.Key, tiny.Node]{NodeID: candidate}))
	})
}

// TestRoutingProbeResponseSurvivesNotificationFlood checks that a probe response is accepted
// while the routing queue is full of connectivity notifications, so the node that answered stays
// in the routing table.
func TestRoutingProbeResponseSurvivesNotificationFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := kadtest.CtxBubble(t)

		_, nodes, err := linearTopology(4)
		require.NoError(t, err)

		cfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
		cfg.Network.Capacity = 2
		cfg.Routing.QueueCapacity = 4
		cfg.Routing.ProbeCheckInterval = 2 * time.Second
		cfg.Routing.ConnectivityCheckTimeout = 2 * time.Second

		// the event loop is stopped so the test drives the routing behaviour itself
		c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, cfg)
		require.NoError(t, err)
		c.stopEventLoop()
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		rb := c.routingBehaviour.(*RoutingBehaviour[tiny.Key, tiny.Node])

		// the linear topology puts the second node in the first node's routing table
		checked := nodes[1].NodeID
		rb.Notify(ctx, &EventRoutingUpdated[tiny.Key, tiny.Node]{NodeID: checked})
		DrainBehaviour(t, ctx, rb)

		time.Sleep(cfg.Routing.ProbeCheckInterval + time.Second)
		var probe *EventOutboundGetCloserNodes[tiny.Key, tiny.Node]
		for _, ev := range PerformWhileReady(t, ctx, rb) {
			if oev, ok := ev.(*EventOutboundGetCloserNodes[tiny.Key, tiny.Node]); ok && oev.ActivityID == routing.ProbeActivityID {
				probe = oev
			}
		}
		require.NotNil(t, probe)
		require.Equal(t, checked, probe.To)

		// inbound requests from other nodes fill the queue with connectivity notifications
		for range cfg.Routing.QueueCapacity {
			rb.Notify(ctx, &EventNotifyConnectivity[tiny.Key, tiny.Node]{NodeID: nodes[2].NodeID})
		}

		// the checked node answers
		probe.Notify.Notify(ctx, &EventGetCloserNodesSuccess[tiny.Key, tiny.Node]{
			ActivityID:  probe.ActivityID,
			To:          probe.To,
			Target:      probe.Target,
			CloserNodes: []tiny.Node{nodes[2].NodeID},
		})
		DrainBehaviour(t, ctx, rb)

		// a dropped response would leave the check to pass its deadline and remove the node
		time.Sleep(cfg.Routing.ConnectivityCheckTimeout + time.Second)
		rb.Notify(ctx, &EventRoutingPoll{})
		DrainBehaviour(t, ctx, rb)

		_, found := nodes[0].RoutingTable.GetNode(checked.Key())
		require.True(t, found, "node that answered was removed from the routing table")
	})
}
