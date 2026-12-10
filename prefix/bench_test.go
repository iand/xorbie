package prefix

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/kadtest"
	"github.com/ipfs/go-libdht/kad/key/bitstr"
)

// BenchmarkTable measures a table of 256 and 4096 regions: locating a key, observing a region
// without changing its shape, and a cycle that splits a region in two and merges the halves back.
// The split-merge cycle is three observations.
func BenchmarkTable(b *testing.B) {
	for _, plen := range []int{8, 12} {
		cfg := DefaultConfig()
		cfg.InitialPrefixLen = plen
		region := bitstr.Key(strings.Repeat("0", plen))
		rng := rand.New(rand.NewPCG(7, uint64(plen)))

		inRegion := func(n int) []kadtest.Key32 {
			members := make([]kadtest.Key32, n)
			for i := range members {
				k := rng.Uint32() >> (plen + 1)
				if i%2 == 1 {
					k |= 1 << (31 - plen)
				}
				members[i] = kadtest.Key32(k)
			}
			return members
		}
		steady := inRegion(cfg.MaxPopulation / 2)
		crowded := inRegion(cfg.MaxPopulation + 1)
		now := time.Now()

		newTable := func(b *testing.B) *Table[kadtest.Key32] {
			tbl, err := NewTable[kadtest.Key32](cfg)
			if err != nil {
				b.Fatalf("new table: %v", err)
			}
			return tbl
		}

		b.Run(fmt.Sprintf("regions=%d/op=locate", 1<<plen), func(b *testing.B) {
			tbl := newTable(b)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Locate(kadtest.Key32(rng.Uint32()))
			}
		})

		b.Run(fmt.Sprintf("regions=%d/op=observe", 1<<plen), func(b *testing.B) {
			tbl := newTable(b)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Observe(region, steady, now)
			}
		})

		b.Run(fmt.Sprintf("regions=%d/op=split-merge", 1<<plen), func(b *testing.B) {
			tbl := newTable(b)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, added := tbl.Observe(region, crowded, now); len(added) != 2 {
					b.Fatalf("split added %d regions, want 2", len(added))
				}
				tbl.Observe(region+"0", nil, now)
				if _, added := tbl.Observe(region+"1", nil, now); len(added) != 1 {
					b.Fatalf("merge added %d regions, want 1", len(added))
				}
			}
		})
	}
}
