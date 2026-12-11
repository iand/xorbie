package query

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/internal/tiny"
)

var (
	_ NodeIter[tiny.Key, tiny.Node] = (*ClosestNodesIter[tiny.Key, tiny.Node])(nil)
	_ NodeIter[tiny.Key, tiny.Node] = (*SequentialIter[tiny.Key, tiny.Node])(nil)
)

// TestNodeIterAll checks the order in which each iterator yields its nodes, and that it stops
// yielding when the loop over it ends early.
func TestNodeIterAll(t *testing.T) {
	target := tiny.Key(0b00000001)
	a := tiny.NewNode(0b00000100) // 4, distance 5
	b := tiny.NewNode(0b00001000) // 8, distance 9
	c := tiny.NewNode(0b00010000) // 16, distance 17
	d := tiny.NewNode(0b00100000) // 32, distance 33

	kinds := []struct {
		name  string
		new   func() NodeIter[tiny.Key, tiny.Node]
		order []tiny.Node // the order expected when nodes are added as b, d, a, c
	}{
		{
			name:  "closest",
			new:   func() NodeIter[tiny.Key, tiny.Node] { return NewClosestNodesIter[tiny.Key, tiny.Node](target) },
			order: []tiny.Node{a, b, c, d},
		},
		{
			name:  "sequential",
			new:   func() NodeIter[tiny.Key, tiny.Node] { return NewSequentialIter[tiny.Key, tiny.Node]() },
			order: []tiny.Node{b, d, a, c},
		},
	}

	limits := []struct {
		name  string
		limit int // the number of nodes after which the loop breaks, zero to run to the end
		want  int // the number of nodes the loop sees
	}{
		{name: "all", limit: 0, want: 4},
		{name: "break after first", limit: 1, want: 1},
		{name: "break after three", limit: 3, want: 3},
	}

	for _, kind := range kinds {
		t.Run(kind.name+"/empty", func(t *testing.T) {
			for range kind.new().All() {
				t.Fatal("empty iterator yielded a node")
			}
		})
		for _, lc := range limits {
			t.Run(kind.name+"/"+lc.name, func(t *testing.T) {
				iter := kind.new()
				for _, n := range []tiny.Node{b, d, a, c} {
					iter.Add(&NodeStatus[tiny.Key, tiny.Node]{NodeID: n})
				}

				var got []tiny.Node
				for ns := range iter.All() {
					got = append(got, ns.NodeID)
					if len(got) == lc.limit {
						break
					}
				}
				require.Equal(t, kind.order[:lc.want], got)
			})
		}
	}
}
