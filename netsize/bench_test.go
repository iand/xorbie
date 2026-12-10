package netsize

import (
	"math/rand"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/key/bit256"
)

// BenchmarkEstimator measures the estimator once its window is full: tracking the 20 closest
// nodes of one finished lookup, and making an estimate from every observation held.
func BenchmarkEstimator(b *testing.B) {
	network := newNetwork(1, 10_000)
	rng := rand.New(rand.NewSource(2))
	type lookup struct {
		target  bit256.Key
		closest []node
	}
	lookups := make([]lookup, 64)
	for i := range lookups {
		target := randomKey(rng)
		lookups[i] = lookup{target: target, closest: closest(network, target, 20)}
	}
	now := time.Now()
	full := func(b *testing.B) *Estimator[bit256.Key, node] {
		e, err := New[bit256.Key, node](nil)
		if err != nil {
			b.Fatalf("new estimator: %v", err)
		}
		for i := range DefaultConfig().MaxObservations {
			l := lookups[i%len(lookups)]
			if err := e.Track(now, l.target, l.closest); err != nil {
				b.Fatalf("track: %v", err)
			}
		}
		return e
	}

	b.Run("op=track", func(b *testing.B) {
		e := full(b)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			l := lookups[i%len(lookups)]
			if err := e.Track(now, l.target, l.closest); err != nil {
				b.Fatalf("track: %v", err)
			}
		}
	})

	b.Run("op=estimate", func(b *testing.B) {
		e := full(b)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := e.Estimate(now); err != nil {
				b.Fatalf("estimate: %v", err)
			}
		}
	})
}
