package prefix

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/ipfs/go-libdht/kad/key/bitstr"
	"github.com/stretchr/testify/require"

	"github.com/iand/xorbie/internal/tiny"
)

var epoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func newTinyTable(t *testing.T, cfg *Config) *Table[tiny.Key] {
	t.Helper()
	tbl, err := NewTable[tiny.Key](cfg)
	require.NoError(t, err)
	return tbl
}

// regionByPrefix indexes regions by their prefix string.
func regionByPrefix(regions []Region) map[string]Region {
	m := make(map[string]Region, len(regions))
	for _, r := range regions {
		m[string(r.Prefix)] = r
	}
	return m
}

func TestConfigValidate(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		require.NoError(t, DefaultConfig().Validate())
	})

	t.Run("initial prefix length not negative", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.InitialPrefixLen = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("min population not negative", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.MinPopulation = -1
		require.Error(t, cfg.Validate())
	})

	t.Run("max greater than min", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.MinPopulation = 10
		cfg.MaxPopulation = 10
		require.Error(t, cfg.Validate())
	})

	t.Run("initial prefix length within key length", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.InitialPrefixLen = 9 // tiny keys are 8 bits
		_, err := NewTable[tiny.Key](cfg)
		require.Error(t, err)
	})
}

// TestNewTableSeedsRegions checks that a table seeded with an initial prefix length holds one
// unsurveyed region per prefix of that length.
func TestNewTableSeedsRegions(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 2
	tbl := newTinyTable(t, cfg)

	regions := tbl.Regions()
	require.Len(t, regions, 4)

	byPrefix := regionByPrefix(regions)
	for _, want := range []string{"00", "01", "10", "11"} {
		r, ok := byPrefix[want]
		require.True(t, ok, "missing region %s", want)
		require.Equal(t, 0, r.Population)
		require.True(t, r.LastSurveyed.IsZero())
	}
}

// TestLocate checks that a key maps to the region whose prefix it carries.
func TestLocate(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 2
	tbl := newTinyTable(t, cfg)

	testCases := []struct {
		key  tiny.Key
		want bitstr.Key
	}{
		{tiny.Key(0b00000000), "00"},
		{tiny.Key(0b00111111), "00"},
		{tiny.Key(0b01000000), "01"},
		{tiny.Key(0b10000000), "10"},
		{tiny.Key(0b11111111), "11"},
	}
	for _, tc := range testCases {
		require.Equal(t, tc.want, tbl.Locate(tc.key).Prefix, "key %08b", uint8(tc.key))
	}
}

// TestObserveNoOp checks that a survey result within the population thresholds updates the region
// without changing the trie shape or reporting a delta.
func TestObserveNoOp(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 0
	cfg.MinPopulation = 1
	cfg.MaxPopulation = 3
	tbl := newTinyTable(t, cfg)

	removed, added := tbl.Observe(bitstr.Key(""), []tiny.Key{tiny.Key(0b00000000), tiny.Key(0b10000000)}, epoch)
	require.Empty(t, removed)
	require.Empty(t, added)

	regions := tbl.Regions()
	require.Len(t, regions, 1)
	require.Equal(t, bitstr.Key(""), regions[0].Prefix)
	require.Equal(t, 2, regions[0].Population)
	require.Equal(t, epoch, regions[0].LastSurveyed)
}

// TestObserveSplits checks that a region holding more than MaxPopulation members splits into two,
// partitioning the members by their next bit, and reports the change.
func TestObserveSplits(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 0
	cfg.MinPopulation = 1
	cfg.MaxPopulation = 3
	tbl := newTinyTable(t, cfg)

	members := []tiny.Key{
		tiny.Key(0b00000000),
		tiny.Key(0b01000000),
		tiny.Key(0b10000000),
		tiny.Key(0b11000000),
	}
	removed, added := tbl.Observe(bitstr.Key(""), members, epoch)
	require.ElementsMatch(t, []bitstr.Key{""}, removed)
	require.ElementsMatch(t, []bitstr.Key{"0", "1"}, added)

	byPrefix := regionByPrefix(tbl.Regions())
	require.Len(t, byPrefix, 2)
	require.Equal(t, 2, byPrefix["0"].Population)
	require.Equal(t, 2, byPrefix["1"].Population)
}

// TestObserveSplitsRecursively checks that a split whose halves still exceed MaxPopulation keeps
// splitting until every region is within the threshold.
func TestObserveSplitsRecursively(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 0
	cfg.MinPopulation = 0
	cfg.MaxPopulation = 1
	tbl := newTinyTable(t, cfg)

	members := []tiny.Key{
		tiny.Key(0b00000000),
		tiny.Key(0b01000000),
		tiny.Key(0b10000000),
		tiny.Key(0b11000000),
	}
	removed, added := tbl.Observe(bitstr.Key(""), members, epoch)
	require.ElementsMatch(t, []bitstr.Key{""}, removed)
	require.ElementsMatch(t, []bitstr.Key{"00", "01", "10", "11"}, added)

	byPrefix := regionByPrefix(tbl.Regions())
	require.Len(t, byPrefix, 4)
	for _, p := range []string{"00", "01", "10", "11"} {
		require.Equal(t, 1, byPrefix[p].Population, "region %s", p)
	}
}

// TestObserveMergesSurveyedSiblings checks that two sibling regions, once both surveyed and sparse,
// merge into their parent, and that an unsurveyed sibling does not trigger a merge.
func TestObserveMergesSurveyedSiblings(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 2
	cfg.MinPopulation = 1
	cfg.MaxPopulation = 3
	tbl := newTinyTable(t, cfg)

	// survey "00" sparse; its sibling "01" is still unsurveyed, so no merge and no delta
	removed, added := tbl.Observe(bitstr.Key("00"), nil, epoch)
	require.Empty(t, removed)
	require.Empty(t, added)
	require.Len(t, tbl.Regions(), 4)

	// survey "01" sparse; both siblings are now surveyed and sparse, so they merge
	removed, added = tbl.Observe(bitstr.Key("01"), nil, epoch.Add(time.Minute))
	require.ElementsMatch(t, []bitstr.Key{"00", "01"}, removed)
	require.ElementsMatch(t, []bitstr.Key{"0"}, added)

	byPrefix := regionByPrefix(tbl.Regions())
	require.Len(t, byPrefix, 3)
	merged, ok := byPrefix["0"]
	require.True(t, ok)
	require.Equal(t, 0, merged.Population)
	// the merged region keeps the earlier (staler) freshness
	require.Equal(t, epoch, merged.LastSurveyed)
}

// TestObserveMergeCascadesToRoot checks that a merge whose result can merge with its own sibling
// keeps merging, and that every region the cascade removed is reported.
func TestObserveMergeCascadesToRoot(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 2
	cfg.MinPopulation = 1
	cfg.MaxPopulation = 3
	tbl := newTinyTable(t, cfg)

	tbl.Observe(bitstr.Key("00"), nil, epoch)
	tbl.Observe(bitstr.Key("01"), nil, epoch)
	tbl.Observe(bitstr.Key("10"), nil, epoch)

	// "11" merges with "10" into "1", which then merges with "0" into the root
	removed, added := tbl.Observe(bitstr.Key("11"), nil, epoch)
	require.Equal(t, []bitstr.Key{"0", "10", "11"}, removed)
	require.Equal(t, []bitstr.Key{""}, added)

	regions := tbl.Regions()
	require.Len(t, regions, 1)
	require.Equal(t, bitstr.Key(""), regions[0].Prefix)
}

// TestObserveStalePrefix checks that observing a prefix that no longer names a region, because it
// was merged away or has since split, leaves the table unchanged and reports nothing.
func TestObserveStalePrefix(t *testing.T) {
	testCases := []struct {
		name   string
		prefix bitstr.Key
	}{
		{name: "merged away", prefix: "000"},
		{name: "split", prefix: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.InitialPrefixLen = 2
			cfg.MinPopulation = 1
			cfg.MaxPopulation = 3
			tbl := newTinyTable(t, cfg)
			before := tbl.Regions()

			removed, added := tbl.Observe(tc.prefix, []tiny.Key{tiny.Key(0)}, epoch)
			require.Empty(t, removed)
			require.Empty(t, added)
			require.Equal(t, before, tbl.Regions())
		})
	}
}

// TestObserveMatchesRegionDiff checks, over random sequences of observations, that Observe
// reports exactly the regions that differ between the region lists before and after it, in the
// order the region lists hold them.
func TestObserveMatchesRegionDiff(t *testing.T) {
	for seed := range uint64(50) {
		rng := rand.New(rand.NewPCG(seed, 11))
		cfg := DefaultConfig()
		cfg.InitialPrefixLen = rng.IntN(5)
		cfg.MinPopulation = 1
		cfg.MaxPopulation = 3
		tbl := newTinyTable(t, cfg)

		for step := range 300 {
			before := tbl.Regions()
			var prefix bitstr.Key
			if rng.IntN(5) == 0 {
				prefix = randomPrefix(rng, rng.IntN(6))
			} else {
				prefix = before[rng.IntN(len(before))].Prefix
			}
			members := make([]tiny.Key, rng.IntN(7))
			for i := range members {
				members[i] = randomKeyIn(rng, prefix)
			}

			removed, added := tbl.Observe(prefix, members, epoch.Add(time.Duration(step)*time.Minute))
			wantRemoved, wantAdded := regionDiff(before, tbl.Regions())
			require.Equal(t, wantRemoved, removed, "seed %d step %d prefix %q removed", seed, step, prefix)
			require.Equal(t, wantAdded, added, "seed %d step %d prefix %q added", seed, step, prefix)
		}
	}
}

// regionDiff returns the prefixes of the regions in old but not next, and in next but not old,
// each in the order of its list. It returns nil for an empty difference.
func regionDiff(old, next []Region) (removed, added []bitstr.Key) {
	oldSet := make(map[bitstr.Key]bool, len(old))
	for _, r := range old {
		oldSet[r.Prefix] = true
	}
	nextSet := make(map[bitstr.Key]bool, len(next))
	for _, r := range next {
		nextSet[r.Prefix] = true
	}
	for _, r := range old {
		if !nextSet[r.Prefix] {
			removed = append(removed, r.Prefix)
		}
	}
	for _, r := range next {
		if !oldSet[r.Prefix] {
			added = append(added, r.Prefix)
		}
	}
	return removed, added
}

// randomPrefix returns a random prefix of length n.
func randomPrefix(rng *rand.Rand, n int) bitstr.Key {
	b := make([]byte, n)
	for i := range b {
		b[i] = bitByte(rng.UintN(2))
	}
	return bitstr.Key(b)
}

// randomKeyIn returns a random tiny key that carries prefix.
func randomKeyIn(rng *rand.Rand, prefix bitstr.Key) tiny.Key {
	k := uint8(rng.UintN(256))
	for i := range len(prefix) {
		mask := uint8(1) << (7 - i)
		if prefix.Bit(i) == 1 {
			k |= mask
		} else {
			k &^= mask
		}
	}
	return tiny.Key(k)
}

// TestRegionsTileTheKeyspace checks that after splits every key still maps to exactly one region
// and the regions cover the whole space.
func TestRegionsTileTheKeyspace(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 1
	cfg.MinPopulation = 0
	cfg.MaxPopulation = 1
	tbl := newTinyTable(t, cfg)

	tbl.Observe(bitstr.Key("0"), []tiny.Key{
		tiny.Key(0b00000000),
		tiny.Key(0b00100000),
		tiny.Key(0b01000000),
		tiny.Key(0b01100000),
	}, epoch)

	regions := tbl.Regions()

	// the prefixes form a complete cover: the fractions of the space they cover sum to one
	total := 0
	for _, r := range regions {
		total += 1 << (8 - len(r.Prefix))
	}
	require.Equal(t, 1<<8, total)

	// every key lands in a region whose prefix it carries
	for k := range 256 {
		key := tiny.Key(k)
		r := tbl.Locate(key)
		require.LessOrEqual(t, len(r.Prefix), 8)
		for i := range len(r.Prefix) {
			require.Equal(t, r.Prefix.Bit(i), key.Bit(i), "key %08b region %s", k, r.Prefix)
		}
	}
}

// TestConcurrentReadsDuringObserve checks that reads run safely while the table is being mutated.
// Run with -race to catch data races between the lock-free reads and the copy-on-write mutations.
func TestConcurrentReadsDuringObserve(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitialPrefixLen = 4 // 16 regions
	cfg.MinPopulation = 0
	cfg.MaxPopulation = 8
	tbl := newTinyTable(t, cfg)

	const rounds = 500

	var wg sync.WaitGroup
	wg.Go(func() {
		for range rounds {
			for k := range 256 {
				tbl.Locate(tiny.Key(k))
			}
			tbl.Regions()
		}
	})

	// each region i has prefix equal to the 4-bit value of i, so a member with i in its top
	// nibble falls in it; observing keeps population at one so the shape does not collapse.
	for range rounds {
		for i := range 16 {
			tbl.Observe(regionPrefix(i), []tiny.Key{tiny.Key(i << 4)}, epoch)
		}
	}

	wg.Wait()
}

// regionPrefix returns the length-4 prefix naming region i.
func regionPrefix(i int) bitstr.Key {
	b := []byte{'0', '0', '0', '0'}
	for j := range 4 {
		if i&(1<<(3-j)) != 0 {
			b[j] = '1'
		}
	}
	return bitstr.Key(b)
}
