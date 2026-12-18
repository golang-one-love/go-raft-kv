package sim

import (
	"math/rand"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// DiskConfig configures the simulated asynchronous disk fsync latency.
type DiskConfig struct {
	MinFsyncTicks uint64
	MaxFsyncTicks uint64
}

type pendingBatch struct {
	batchID node.BatchID
	hs      raft.HardState
	entries []raft.Entry
}

// FakeDisk models a crash-recovery WAL separating a volatile write buffer from
// durable storage. Writes become durable only when CompleteFsync is invoked,
// and Crash discards all un-fsynced volatile batches (docs/design.md §10).
type FakeDisk struct {
	cfg           DiskConfig
	rng           *rand.Rand
	durableHS     raft.HardState
	durableLog    []raft.Entry
	volatile      []pendingBatch
	lastFsyncTick uint64
}

// NewFakeDisk creates a deterministic fake disk backed by rng.
func NewFakeDisk(cfg DiskConfig, rng *rand.Rand) *FakeDisk {
	if cfg.MaxFsyncTicks < cfg.MinFsyncTicks {
		cfg.MaxFsyncTicks = cfg.MinFsyncTicks
	}
	return &FakeDisk{
		cfg: cfg,
		rng: rng,
	}
}

// Write enqueues a Persist batch into the volatile buffer and returns the
// logical tick when its FIFO fsync completes.
func (d *FakeDisk) Write(now uint64, batch node.Persist) uint64 {
	d.volatile = append(d.volatile, pendingBatch{
		batchID: batch.BatchID,
		hs:      batch.HS,
		entries: cloneEntries(batch.Entries),
	})

	delay := d.sampleDelay()
	start := now
	if d.lastFsyncTick > start {
		start = d.lastFsyncTick
	}
	doneTick := saturatingAdd(start, delay)
	d.lastFsyncTick = doneTick
	return doneTick
}

// CompleteFsync moves the head volatile batch into durable storage in strict
// FIFO order (docs/design.md §8). It returns false if batchID was already
// discarded (e.g., due to a crash) or does not match the next FIFO batch.
func (d *FakeDisk) CompleteFsync(batchID node.BatchID) bool {
	if len(d.volatile) == 0 || d.volatile[0].batchID != batchID {
		return false
	}

	b := d.volatile[0]
	d.volatile = d.volatile[1:]

	if b.hs != (raft.HardState{}) {
		d.durableHS = b.hs
	}
	for _, e := range b.entries {
		d.appendDurableEntry(e)
	}
	return true
}

// Crash discards the volatile buffer while preserving durable state.
func (d *FakeDisk) Crash() {
	d.volatile = nil
	d.lastFsyncTick = 0
}

// Recover returns deep copies of the durable HardState and log entries.
func (d *FakeDisk) Recover() (raft.HardState, []raft.Entry) {
	return d.durableHS, cloneEntries(d.durableLog)
}

// PendingCount returns the number of volatile batches awaiting fsync.
func (d *FakeDisk) PendingCount() int {
	return len(d.volatile)
}

func (d *FakeDisk) appendDurableEntry(e raft.Entry) {
	if e.Index > 0 {
		for i := range d.durableLog {
			if d.durableLog[i].Index >= e.Index {
				d.durableLog = d.durableLog[:i]
				break
			}
		}
	}
	d.durableLog = append(d.durableLog, raft.Entry{
		Term:  e.Term,
		Index: e.Index,
		Cmd:   cloneBytes(e.Cmd),
	})
}

func (d *FakeDisk) sampleDelay() uint64 {
	return sampleUniformRange(d.rng, d.cfg.MinFsyncTicks, d.cfg.MaxFsyncTicks)
}
