package xorbie

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/key"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/netsize"
)

// meterName and tracerName name this package as the source of the telemetry it emits.
const (
	meterName  = "github.com/iand/xorbie"
	tracerName = "github.com/iand/xorbie"
)

// Telemetry is the struct that holds a reference to all metrics and the tracer used
// by the coordinator and its components.
// Make sure to also register the [MeterProviderOpts] with your custom or the global
// [metric.MeterProvider].
type Telemetry struct {
	Tracer trace.Tracer

	// eventLoopBusySeconds accumulates the time the event loop has spent performing work.
	//
	// This is a lower bound since event loops may complete faster than the platform's
	// clock resolution.
	eventLoopBusySeconds metric.Float64Counter

	// eventLoopPasses counts the passes the event loop has made.
	eventLoopPasses metric.Int64Counter
}

// NewTelemetry initializes a Telemetry struct with the given meter and tracer providers.
func NewTelemetry(meterProvider metric.MeterProvider, tracerProvider trace.TracerProvider) (*Telemetry, error) {
	meter := meterProvider.Meter(meterName)

	t := &Telemetry{
		Tracer: tracerProvider.Tracer(tracerName),
	}

	var err error

	t.eventLoopBusySeconds, err = meter.Float64Counter(
		"coordinator_event_loop_busy_seconds",
		metric.WithDescription("Total time the coordinator's event loop has spent performing work"),
	)
	if err != nil {
		return nil, fmt.Errorf("create coordinator_event_loop_busy_seconds counter: %w", err)
	}

	t.eventLoopPasses, err = meter.Int64Counter(
		"coordinator_event_loop_passes",
		metric.WithDescription("Total number of passes the coordinator's event loop has made"),
	)
	if err != nil {
		return nil, fmt.Errorf("create coordinator_event_loop_passes counter: %w", err)
	}

	return t, nil
}

// registerNetworkSizeGauges registers the network size gauges on meter and a callback that
// observes all four from one call to estimate per collection.
func registerNetworkSizeGauges(meter metric.Meter, estimate func(time.Time) (netsize.Estimate, error)) (metric.Registration, error) {
	size, err := meter.Int64ObservableGauge(
		"network_size",
		metric.WithDescription("Estimated number of nodes in the network"),
	)
	if err != nil {
		return nil, fmt.Errorf("create network_size gauge: %w", err)
	}

	stderr, err := meter.Float64ObservableGauge(
		"network_size_stderr",
		metric.WithDescription("Standard error of the network size estimate"),
	)
	if err != nil {
		return nil, fmt.Errorf("create network_size_stderr gauge: %w", err)
	}

	fit, err := meter.Float64ObservableGauge(
		"network_size_fit",
		metric.WithDescription("Goodness of fit of the network size estimate"),
	)
	if err != nil {
		return nil, fmt.Errorf("create network_size_fit gauge: %w", err)
	}

	samples, err := meter.Int64ObservableGauge(
		"network_size_samples",
		metric.WithDescription("Number of samples behind the network size estimate"),
	)
	if err != nil {
		return nil, fmt.Errorf("create network_size_samples gauge: %w", err)
	}

	reg, err := meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		est, err := estimate(time.Now())
		if err != nil {
			return nil
		}
		o.ObserveInt64(size, int64(est.Size))
		o.ObserveFloat64(stderr, est.StdErr)
		o.ObserveFloat64(fit, est.Fit)
		o.ObserveInt64(samples, int64(est.Samples))
		return nil
	}, size, stderr, fit, samples)
	if err != nil {
		return nil, fmt.Errorf("register network size callback: %w", err)
	}

	return reg, nil
}

// logAttrNodeID returns a log attribute carrying a node's identifier, formatted only when the
// record is written.
func logAttrNodeID[K kad.Key[K], N kad.NodeID[K]](n N) slog.Attr {
	return slog.Any("node_id", nodeIDLogValue[K, N]{n: n})
}

// logAttrKey returns a log attribute carrying a Kademlia key in hexadecimal form, formatted only
// when the record is written.
func logAttrKey[K kad.Key[K]](k K) slog.Attr {
	return slog.Any("key", keyLogValue[K]{k: k})
}

type nodeIDLogValue[K kad.Key[K], N kad.NodeID[K]] struct {
	n N
}

func (v nodeIDLogValue[K, N]) LogValue() slog.Value {
	return slog.StringValue(v.n.String())
}

type keyLogValue[K kad.Key[K]] struct {
	k K
}

func (v keyLogValue[K]) LogValue() slog.Value {
	return slog.StringValue(key.HexString(v.k))
}

// logAttrActivityID returns a log attribute carrying an operation's activity id.
func logAttrActivityID(id coordt.ActivityID) slog.Attr {
	return slog.String("aid", string(id))
}

// RecordEventLoopPass records one pass of the coordinator's event loop and the time it spent
// working. The rate at which that time accumulates is the loop's occupancy: the fraction of
// wall clock time its single worker goroutine is unavailable to take on anything else.
func (t *Telemetry) RecordEventLoopPass(ctx context.Context, busy time.Duration) {
	t.eventLoopBusySeconds.Add(ctx, busy.Seconds())
	t.eventLoopPasses.Add(ctx, 1)
}

// logAttrError returns a log attribute carrying an error.
func logAttrError(err error) slog.Attr {
	return slog.Any("error", err)
}
