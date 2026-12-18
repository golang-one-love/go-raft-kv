package sim

import (
	"math/rand"

	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// NetConfig configures the simulated asynchronous network.
type NetConfig struct {
	MinDelayTicks uint64
	MaxDelayTicks uint64
	DropProb      float64
	DupProb       float64
}

// Delivery represents a scheduled message delivery produced by Network.Send.
type Delivery struct {
	DeliverTick uint64
	Msg         raft.Message
}

type linkKey struct {
	from raft.NodeID
	to   raft.NodeID
}

// Network models an asynchronous, lossy, reordering network with partitions
// and grey-failure delay multipliers.
type Network struct {
	cfg       NetConfig
	rng       *rand.Rand
	blocked   map[linkKey]bool
	delayMult map[raft.NodeID]uint64
}

// NewNetwork creates a deterministic fake network backed by rng.
func NewNetwork(cfg NetConfig, rng *rand.Rand) *Network {
	if cfg.MaxDelayTicks < cfg.MinDelayTicks {
		cfg.MaxDelayTicks = cfg.MinDelayTicks
	}
	return &Network{
		cfg:       cfg,
		rng:       rng,
		blocked:   make(map[linkKey]bool),
		delayMult: make(map[raft.NodeID]uint64),
	}
}

// ApplyChange updates the network connectivity matrix or grey-failure delays.
func (n *Network) ApplyChange(change NetChange) {
	switch change.Kind {
	case NetChangePartition:
		for _, a := range change.GroupA {
			for _, b := range change.GroupB {
				if a == b {
					continue
				}
				n.blocked[linkKey{from: a, to: b}] = true
				n.blocked[linkKey{from: b, to: a}] = true
			}
		}
	case NetChangeHeal:
		clear(n.blocked)
		clear(n.delayMult)
	case NetChangeLinkBlock:
		key := linkKey{from: change.From, to: change.To}
		if change.Blocked {
			n.blocked[key] = true
		} else {
			delete(n.blocked, key)
		}
	case NetChangeNodeDelay:
		if change.DelayMultiplier <= 1 {
			delete(n.delayMult, change.Node)
		} else {
			n.delayMult[change.Node] = change.DelayMultiplier
		}
	}
}

// IsBlocked reports whether directed traffic from -> to is currently dropped.
func (n *Network) IsBlocked(from, to raft.NodeID) bool {
	return n.blocked[linkKey{from: from, to: to}]
}

// DelayMultiplier returns the active grey-failure delay multiplier for id.
func (n *Network) DelayMultiplier(id raft.NodeID) uint64 {
	if mult := n.delayMult[id]; mult > 1 {
		return mult
	}
	return 1
}

// Send evaluates partitions, packet drops, delays, and duplicates for msg.
// If the message is dropped, it returns a non-empty dropReason.
func (n *Network) Send(now uint64, msg raft.Message) ([]Delivery, string) {
	if n.IsBlocked(msg.From, msg.To) {
		return nil, "partition"
	}
	if n.cfg.DropProb > 0 && n.rng.Float64() < n.cfg.DropProb {
		return nil, "drop"
	}

	d1 := n.sampleDelay(msg.From, msg.To)
	deliveries := []Delivery{
		{
			DeliverTick: saturatingAdd(now, d1),
			Msg:         cloneMessage(msg),
		},
	}

	if n.cfg.DupProb > 0 && n.rng.Float64() < n.cfg.DupProb {
		d2 := n.sampleDelay(msg.From, msg.To)
		deliveries = append(deliveries, Delivery{
			DeliverTick: saturatingAdd(now, d2),
			Msg:         cloneMessage(msg),
		})
	}

	return deliveries, ""
}

func (n *Network) sampleDelay(from, to raft.NodeID) uint64 {
	base := sampleUniformRange(n.rng, n.cfg.MinDelayTicks, n.cfg.MaxDelayTicks)
	mult := max(n.DelayMultiplier(from), n.DelayMultiplier(to))
	if base == 0 && mult > 1 {
		return mult
	}
	return saturatingMul(base, mult)
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func cloneEntries(entries []raft.Entry) []raft.Entry {
	if entries == nil {
		return nil
	}
	out := make([]raft.Entry, len(entries))
	for i, e := range entries {
		out[i] = raft.Entry{
			Term:  e.Term,
			Index: e.Index,
			Cmd:   cloneBytes(e.Cmd),
		}
	}
	return out
}

func cloneMessage(m raft.Message) raft.Message {
	m.Entries = cloneEntries(m.Entries)
	return m
}
