package coordt

import (
	"context"
	"reflect"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Attribute keys used when tracing the execution of a state machine.
const (
	AttrKeyInEvent  = "in_event"
	AttrKeyOutEvent = "out_event"
)

// AttrInEvent creates an attribute that records the type of an event being supplied to a state machine.
func AttrInEvent(t any) attribute.KeyValue {
	return attribute.String(AttrKeyInEvent, typeName(t))
}

// AttrOutEvent creates an attribute that records the type of an event being returned by a state machine.
func AttrOutEvent(t any) attribute.KeyValue {
	return attribute.String(AttrKeyOutEvent, typeName(t))
}

// StartSpan starts a span named name with tracer, or returns ctx unchanged and a span that records nothing when tracer is the no-op tracer.
func StartSpan(ctx context.Context, tracer trace.Tracer, name string) (context.Context, trace.Span) {
	if _, ok := tracer.(tracenoop.Tracer); ok {
		return ctx, noopSpan
	}
	return tracer.Start(ctx, name)
}

var noopSpan trace.Span = tracenoop.Span{}

// SetInEvent records the type of the event supplied to a state machine on span when span is recording.
func SetInEvent(span trace.Span, ev any) {
	if span.IsRecording() {
		span.SetAttributes(AttrInEvent(ev))
	}
}

// SetOutEvent records the type of the event returned by a state machine on span when span is recording.
func SetOutEvent(span trace.Span, ev any) {
	if span.IsRecording() {
		span.SetAttributes(AttrOutEvent(ev))
	}
}

func typeName(t any) string {
	if t == nil {
		return "<nil>"
	}
	return reflect.TypeOf(t).String()
}

// NoopTracer returns a tracer that does not emit traces. It is the default for any
// component that has not been given a tracer.
func NoopTracer() trace.Tracer {
	return tracenoop.NewTracerProvider().Tracer("")
}

// NoopMeter returns a meter that does not record or emit metrics. It is the default
// for any component that has not been given a meter.
func NoopMeter() metric.Meter {
	return noop.NewMeterProvider().Meter("")
}
