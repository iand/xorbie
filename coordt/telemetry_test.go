package coordt

import (
	"context"
	"testing"

	"github.com/ipfs/go-libdht/kad/kadtest"
)

// TestStartSpanNoopDoesNotAllocate checks that starting a span with the no-op tracer allocates
// nothing and leaves the context unchanged.
func TestStartSpanNoopDoesNotAllocate(t *testing.T) {
	tracer := NoopTracer()
	ctx := context.Background()

	allocs := testing.AllocsPerRun(100, func() {
		got, span := StartSpan(ctx, tracer, "test")
		span.End()
		if got != ctx {
			t.Fatal("context was replaced")
		}
	})
	if allocs != 0 {
		t.Errorf("StartSpan allocated %v times per call, want 0", allocs)
	}
}

type testEvent struct{}

type testGenericEvent[K any] struct{}

func TestAttrEventTypeName(t *testing.T) {
	var nilEvent *testEvent

	testCases := []struct {
		name string
		ev   any
		want string
	}{
		{name: "pointer", ev: &testEvent{}, want: "*coordt.testEvent"},
		{name: "value", ev: testEvent{}, want: "coordt.testEvent"},
		{name: "generic", ev: &testGenericEvent[kadtest.Key32]{}, want: "*coordt.testGenericEvent[github.com/ipfs/go-libdht/kad/kadtest.Key32]"},
		{name: "typed nil", ev: nilEvent, want: "*coordt.testEvent"},
		{name: "nil", ev: nil, want: "<nil>"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AttrInEvent(tc.ev); got.Key != AttrKeyInEvent || got.Value.AsString() != tc.want {
				t.Errorf("AttrInEvent = %s=%q, want %s=%q", got.Key, got.Value.AsString(), AttrKeyInEvent, tc.want)
			}
			if got := AttrOutEvent(tc.ev); got.Key != AttrKeyOutEvent || got.Value.AsString() != tc.want {
				t.Errorf("AttrOutEvent = %s=%q, want %s=%q", got.Key, got.Value.AsString(), AttrKeyOutEvent, tc.want)
			}
		})
	}
}
