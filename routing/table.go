package routing

import (
	"github.com/ipfs/go-libdht/kad"
)

// RoutingTableCpl is a routing table that also reports common prefix lengths.
//
// A RoutingTableCpl must be safe for concurrent use. The state machines in this package add and
// remove nodes on the coordinator's event loop while other goroutines read the table: the
// coordinator's GetClosestNodes and IsRoutable run on the caller's goroutine, and a driver may
// read the table to answer requests from other nodes. The trie table in go-libdht's kad/triert
// package meets this requirement.
type RoutingTableCpl[K kad.Key[K], N kad.NodeID[K]] interface {
	kad.RoutingTable[K, N]

	// Cpl returns the longest common prefix length the supplied key shares with the table's key.
	Cpl(kk K) int

	// CplSize returns the number of nodes in the table whose longest common prefix with the table's key is of length cpl.
	CplSize(cpl int) int
}
