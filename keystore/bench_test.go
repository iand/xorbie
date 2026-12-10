package keystore_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/ipfs/go-libdht/kad/kadtest"
	"github.com/ipfs/go-libdht/kad/key/bitstr"

	"github.com/iand/xorbie/keystore"
)

// BenchmarkAdd measures adding a key to a keystore that already holds a given number of keys.
func BenchmarkAdd(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			ks := benchKeystore(n)
			rng := rand.New(rand.NewPCG(5, uint64(n)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ks.Add(kadtest.Key32(rng.Uint32()))
			}
		})
	}
}

// BenchmarkKeysUnder measures enumerating every key under a prefix, for keystores of 10,000 and
// 100,000 keys and prefixes that select all of them, a sixteenth of them and about one in four
// thousand.
func BenchmarkKeysUnder(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		ks := benchKeystore(n)
		for _, plen := range []int{0, 4, 12} {
			prefix := bitstr.Key(strings.Repeat("0", plen))
			b.Run(fmt.Sprintf("keys=%d/prefix=%d", n, plen), func(b *testing.B) {
				found := 0
				b.ReportAllocs()
				for range b.N {
					for range ks.KeysUnder(prefix) {
						found++
					}
				}
				b.ReportMetric(float64(found)/float64(b.N), "keys/op")
			})
		}
	}
}

func benchKeystore(n int) *keystore.Trie[kadtest.Key32] {
	rng := rand.New(rand.NewPCG(6, uint64(n)))
	ks := keystore.New[kadtest.Key32]()
	for range n {
		ks.Add(kadtest.Key32(rng.Uint32()))
	}
	return ks
}
