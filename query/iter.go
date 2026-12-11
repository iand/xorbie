package query

import (
	"iter"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/key"
	"github.com/ipfs/go-libdht/kad/trie"
)

// A NodeIter iterates nodes according to some strategy.
type NodeIter[K kad.Key[K], N kad.NodeID[K]] interface {
	// Add adds node information to the iterator
	Add(*NodeStatus[K, N])

	// Find returns the node information corresponding to the given Kademlia key
	Find(K) (*NodeStatus[K, N], bool)

	// All returns an iterator over the node information held, in the order of the strategy.
	All() iter.Seq[*NodeStatus[K, N]]
}

// A ClosestNodesIter iterates nodes in order of ascending distance from a key.
type ClosestNodesIter[K kad.Key[K], N kad.NodeID[K]] struct {
	// target is the key whose distance to a node determines the position of that node in the iterator.
	target K

	// nodelist holds the nodes discovered so far, ordered by increasing distance from the target.
	nodes *trie.Trie[K, *NodeStatus[K, N]]
}

// NewClosestNodesIter creates a new ClosestNodesIter
func NewClosestNodesIter[K kad.Key[K], N kad.NodeID[K]](target K) *ClosestNodesIter[K, N] {
	return &ClosestNodesIter[K, N]{
		target: target,
		nodes:  trie.New[K, *NodeStatus[K, N]](),
	}
}

func (ci *ClosestNodesIter[K, N]) Add(ni *NodeStatus[K, N]) {
	ci.nodes.Add(ni.NodeID.Key(), ni)
}

func (ci *ClosestNodesIter[K, N]) Find(k K) (*NodeStatus[K, N], bool) {
	found, ni := trie.Find(ci.nodes, k)
	return ni, found
}

// All returns an iterator over the node information held, in order of increasing distance from
// the target. The iterator walks the nodes as it yields them, so a loop that stops early costs
// only the nodes it has seen.
func (ci *ClosestNodesIter[K, N]) All() iter.Seq[*NodeStatus[K, N]] {
	return func(yield func(*NodeStatus[K, N]) bool) {
		for _, ns := range trie.ByDistance(ci.nodes, ci.target) {
			if !yield(ns) {
				return
			}
		}
	}
}

// A SequentialIter iterates nodes in the order they were added to the iterator.
type SequentialIter[K kad.Key[K], N kad.NodeID[K]] struct {
	// nodelist holds the nodes discovered so far, ordered by increasing distance from the target.
	nodes []*NodeStatus[K, N]
}

// NewSequentialIter creates a new SequentialIter
func NewSequentialIter[K kad.Key[K], N kad.NodeID[K]]() *SequentialIter[K, N] {
	return &SequentialIter[K, N]{
		nodes: make([]*NodeStatus[K, N], 0),
	}
}

func (si *SequentialIter[K, N]) Add(ni *NodeStatus[K, N]) {
	si.nodes = append(si.nodes, ni)
}

// Find returns the node information corresponding to the given Kademlia key. It uses a linear
// search which makes it unsuitable for large numbers of entries.
func (si *SequentialIter[K, N]) Find(k K) (*NodeStatus[K, N], bool) {
	for i := range si.nodes {
		if key.Equal(k, si.nodes[i].NodeID.Key()) {
			return si.nodes[i], true
		}
	}

	return nil, false
}

// All returns an iterator over the node information held, in the order it was added.
func (si *SequentialIter[K, N]) All() iter.Seq[*NodeStatus[K, N]] {
	return func(yield func(*NodeStatus[K, N]) bool) {
		for _, ns := range si.nodes {
			if !yield(ns) {
				return
			}
		}
	}
}
