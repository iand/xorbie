package coordt

import (
	"testing"

	"github.com/ipfs/go-libdht/kad/kadtest"
)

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
