package sim

import (
	"math"
	"math/rand"
	"slices"

	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// RNGStreams holds isolated deterministic PRNG streams derived in a fixed order
// from a single master seed (docs/design.md §10):
//  1. Network
//  2. Per-node streams in ascending NodeID order
//  3. Scenario generator
type RNGStreams struct {
	Master   int64
	Network  *rand.Rand
	Nodes    map[raft.NodeID]*rand.Rand
	Scenario *rand.Rand
}

// NewRNGStreams derives isolated PRNG streams from masterSeed for the given
// node IDs. The input slice is sorted and deduplicated so stream derivation is
// independent of caller slice ordering.
func NewRNGStreams(masterSeed int64, nodeIDs []raft.NodeID) *RNGStreams {
	sorted := sortedUniqueNodeIDs(nodeIDs)
	master := rand.New(rand.NewSource(masterSeed))

	streams := &RNGStreams{
		Master:  masterSeed,
		Network: rand.New(rand.NewSource(master.Int63())),
		Nodes:   make(map[raft.NodeID]*rand.Rand, len(sorted)),
	}
	for _, id := range sorted {
		streams.Nodes[id] = rand.New(rand.NewSource(master.Int63()))
	}
	streams.Scenario = rand.New(rand.NewSource(master.Int63()))
	return streams
}

// Node returns the PRNG stream assigned to the given node ID.
func (r *RNGStreams) Node(id raft.NodeID) *rand.Rand {
	return r.Nodes[id]
}

func sortedUniqueNodeIDs(ids []raft.NodeID) []raft.NodeID {
	if len(ids) == 0 {
		return nil
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

func sampleUniformRange(rng *rand.Rand, minVal, maxVal uint64) uint64 {
	if maxVal <= minVal {
		return minVal
	}
	diff := maxVal - minVal
	if diff == math.MaxUint64 {
		return rng.Uint64()
	}
	span := diff + 1
	if span <= math.MaxInt64 {
		return minVal + uint64(rng.Int63n(int64(span)))
	}
	limit := math.MaxUint64 - (math.MaxUint64 % span)
	for {
		v := rng.Uint64()
		if v < limit {
			return minVal + (v % span)
		}
	}
}

func saturatingAdd(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

func saturatingMul(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if math.MaxUint64/a < b {
		return math.MaxUint64
	}
	return a * b
}
