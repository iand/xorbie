package xorbie

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/internal/kadtest"
	"github.com/iand/xorbie/internal/tiny"
	"github.com/iand/xorbie/netsize"
)

// collectSums reads every instrument the reader holds and returns the single data point of
// each sum instrument, keyed by instrument name.
func collectSums(t *testing.T, reader sdkmetric.Reader) map[string]float64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	sums := map[string]float64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					sums[m.Name] = float64(dp.Value)
				}
			case metricdata.Sum[float64]:
				for _, dp := range data.DataPoints {
					sums[m.Name] = dp.Value
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					sums[m.Name] = float64(dp.Value)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					sums[m.Name] = dp.Value
				}
			}
		}
	}

	return sums
}

// TestTelemetryRecordsEventLoopOccupancy checks that the time the coordinator's event loop
// spends working is reported through the supplied meter provider, so that its occupancy can
// be derived from the rate at which that time accumulates.
func TestTelemetryRecordsEventLoopOccupancy(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	tele, err := NewTelemetry(provider, noop.NewTracerProvider())
	require.NoError(t, err)

	tele.RecordEventLoopPass(ctx, 50*time.Millisecond)
	tele.RecordEventLoopPass(ctx, 150*time.Millisecond)

	sums := collectSums(t, reader)

	require.InDelta(t, 0.2, sums["coordinator_event_loop_busy_seconds"], 1e-9)
	require.Equal(t, float64(2), sums["coordinator_event_loop_passes"])
}

// TestNetworkSizeGaugesEstimateOncePerCollection checks that one collection of the network size
// gauges makes one estimate and observes all four values from it, and that a collection after
// the registration is released makes no estimate.
func TestNetworkSizeGaugesEstimateOncePerCollection(t *testing.T) {
	testCases := []struct {
		name string
		est  netsize.Estimate
		err  error
		want map[string]float64
	}{
		{
			name: "estimate available",
			est:  netsize.Estimate{Size: 1000, StdErr: 12.5, Fit: 1.25, Samples: 40},
			want: map[string]float64{
				"network_size":         1000,
				"network_size_stderr":  12.5,
				"network_size_fit":     1.25,
				"network_size_samples": 40,
			},
		},
		{
			name: "not enough data",
			err:  netsize.ErrNotEnoughData,
			want: map[string]float64{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

			calls := 0
			estimate := func(time.Time) (netsize.Estimate, error) {
				calls++
				return tc.est, tc.err
			}

			reg, err := registerNetworkSizeGauges(provider.Meter(meterName), estimate)
			require.NoError(t, err)

			require.Equal(t, tc.want, collectSums(t, reader))
			require.Equal(t, 1, calls, "estimates made by one collection")

			require.NoError(t, reg.Unregister())
			collectSums(t, reader)
			require.Equal(t, 1, calls, "a collection after Unregister made an estimate")
		})
	}
}

// TestCoordinatorReportsThroughInjectedProvider checks that the instruments held by the
// coordinator and by each of its behaviours reach the meter provider it was configured with,
// rather than the global one the default configuration starts from.
func TestCoordinatorReportsThroughInjectedProvider(t *testing.T) {
	ctx := kadtest.CtxShort(t)

	_, nodes, err := linearTopology(4)
	require.NoError(t, err)

	reader := sdkmetric.NewManualReader()

	ccfg := DefaultCoordinatorConfig[tiny.Key, tiny.Node, tiny.Message]()
	ccfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	c, err := NewCoordinator(nodes[0].NodeID, nodes[0].Router, nodes[0].RoutingTable, ccfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.NoError(t, c.Start())

	qfn := func(ctx context.Context, id tiny.Node, msg tiny.Message, stats coordt.QueryStats) error {
		return nil
	}

	_, _, err = c.QueryClosest(ctx, nodes[3].NodeID.Key(), qfn, &QueryOptions{NumResults: 20})
	require.NoError(t, err)

	sums := collectSums(t, reader)

	require.Positive(t, sums["coordinator_event_loop_passes"], "event loop reported no passes")

	require.Contains(t, sums, "coordinator_event_loop_busy_seconds", "event loop busy time was not reported")

	// the behaviour instruments are registered even when nothing has been dropped, so their
	// presence is what shows the injected provider reached them
	for _, name := range []string{
		"query_inbound_queue_depth",
		"routing_inbound_queue_depth",
		"publish_inbound_queue_depth",
		"network_requests_in_flight",
		"network_node_handlers",
	} {
		require.Contains(t, sums, name)
	}
}

// TestLogAttrKey checks that a key log attribute carries the key's hexadecimal form rather than an
// empty structure.
func TestLogAttrKey(t *testing.T) {
	attr := logAttrKey(tiny.Key(0x2a))

	require.Equal(t, "key", attr.Key)
	v := attr.Value.Resolve()
	require.Equal(t, slog.KindString, v.Kind())
	require.Equal(t, "2a", v.String())
}

// countingNode is a node whose String method counts its calls.
type countingNode struct {
	tiny.Node
	calls *int
}

func (n countingNode) String() string {
	*n.calls++
	return n.Node.String()
}

// TestLogAttrsFormatOnlyWhenWritten checks that node id and key log attributes are formatted only
// when the logger writes the record, and carry the node's string and the key's hexadecimal form
// when it does.
func TestLogAttrsFormatOnlyWhenWritten(t *testing.T) {
	testCases := []struct {
		name      string
		level     slog.Level
		wantCalls int
		wantOut   string
	}{
		{name: "debug off", level: slog.LevelInfo, wantCalls: 0, wantOut: ""},
		{name: "debug on", level: slog.LevelDebug, wantCalls: 1, wantOut: "level=DEBUG msg=probe node_id=2a key=2a\n"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
				Level: tc.level,
				ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
					if a.Key == slog.TimeKey && len(groups) == 0 {
						return slog.Attr{}
					}
					return a
				},
			}))

			calls := 0
			n := countingNode{Node: tiny.NewNode(0x2a), calls: &calls}
			logger.Debug("probe", logAttrNodeID(n), logAttrKey(n.Key()))

			require.Equal(t, tc.wantCalls, calls)
			require.Equal(t, tc.wantOut, buf.String())
		})
	}
}

// TestLogAttrActivityID checks that an activity id log attribute is keyed "aid".
func TestLogAttrActivityID(t *testing.T) {
	attr := logAttrActivityID(coordt.ActivityID("query-7"))

	require.Equal(t, "aid", attr.Key)
	require.Equal(t, slog.KindString, attr.Value.Kind())
	require.Equal(t, "query-7", attr.Value.String())
}
