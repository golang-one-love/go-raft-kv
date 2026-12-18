// Package sim implements the single-threaded deterministic simulator skeleton
// (docs/design.md §10). Inside a simulation run, all time is integer logical
// ticks, all randomness is derived from a master seed, and no goroutines or
// wall-clock APIs are used.
package sim

import (
	"container/heap"
	"fmt"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// EventKind identifies the type of discrete event processed by the simulator.
type EventKind uint8

const (
	EventTick EventKind = iota + 1
	EventDelivery
	EventCrash
	EventRestart
	EventNetChange
	EventClientReq
	EventFsyncDone
)

// String returns the canonical event kind name.
func (k EventKind) String() string {
	switch k {
	case EventTick:
		return "tick"
	case EventDelivery:
		return "deliver"
	case EventCrash:
		return "crash"
	case EventRestart:
		return "restart"
	case EventNetChange:
		return "net_change"
	case EventClientReq:
		return "client_req"
	case EventFsyncDone:
		return "fsync_done"
	default:
		return "unknown"
	}
}

// NetChangeKind identifies a dynamic network topology or fault-profile change.
type NetChangeKind uint8

const (
	NetChangePartition NetChangeKind = iota + 1
	NetChangeHeal
	NetChangeLinkBlock
	NetChangeNodeDelay
)

// String returns the canonical network change name.
func (k NetChangeKind) String() string {
	switch k {
	case NetChangePartition:
		return "partition"
	case NetChangeHeal:
		return "heal"
	case NetChangeLinkBlock:
		return "link_block"
	case NetChangeNodeDelay:
		return "node_delay"
	default:
		return "unknown"
	}
}

// NetChange describes a mutation to the simulated network topology or delays.
type NetChange struct {
	Kind            NetChangeKind
	GroupA          []raft.NodeID
	GroupB          []raft.NodeID
	From            raft.NodeID
	To              raft.NodeID
	Blocked         bool
	Node            raft.NodeID
	DelayMultiplier uint64
}

// Event is a single scheduled item in the simulator's min-heap event queue.
// Ordering is strictly lexicographic by (Tick, Seq).
type Event struct {
	Tick        uint64
	Seq         uint64
	Kind        EventKind
	Node        raft.NodeID
	Incarnation uint64
	Msg         raft.Message
	ClientReq   node.ClientReq
	BatchID     node.BatchID
	NetChange   NetChange
}

// EventQueue is a deterministic min-heap ordered by (Tick, Seq), where Seq is
// a strictly monotonic insertion counter used as the tie-breaker.
type EventQueue struct {
	items       eventHeap
	nextSeq     uint64
	currentTick uint64
}

// NewEventQueue constructs an empty deterministic event queue.
func NewEventQueue() *EventQueue {
	q := &EventQueue{}
	heap.Init(&q.items)
	return q
}

// Schedule inserts ev at the given logical tick and returns its assigned Seq.
// Scheduling an event in the past panics to catch causality violations early.
func (q *EventQueue) Schedule(tick uint64, ev Event) uint64 {
	if tick < q.currentTick {
		panic(fmt.Sprintf("sim: cannot schedule %s at tick %d before current tick %d", ev.Kind, tick, q.currentTick))
	}
	q.nextSeq++
	ev.Tick = tick
	ev.Seq = q.nextSeq
	heap.Push(&q.items, ev)
	return ev.Seq
}

// Pop removes and returns the next event in (Tick, Seq) order.
func (q *EventQueue) Pop() (Event, bool) {
	if len(q.items) == 0 {
		return Event{}, false
	}
	ev := heap.Pop(&q.items).(Event)
	q.currentTick = ev.Tick
	return ev, true
}

// PeekTick returns the tick of the earliest queued event without removing it.
func (q *EventQueue) PeekTick() (uint64, bool) {
	if len(q.items) == 0 {
		return 0, false
	}
	return q.items[0].Tick, true
}

// Len returns the number of queued events.
func (q *EventQueue) Len() int {
	return len(q.items)
}

// CurrentTick returns the logical tick of the most recently popped event.
func (q *EventQueue) CurrentTick() uint64 {
	return q.currentTick
}

type eventHeap []Event

func (h eventHeap) Len() int {
	return len(h)
}

func (h eventHeap) Less(i, j int) bool {
	if h[i].Tick != h[j].Tick {
		return h[i].Tick < h[j].Tick
	}
	return h[i].Seq < h[j].Seq
}

func (h eventHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *eventHeap) Push(x any) {
	*h = append(*h, x.(Event))
}

func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	ev := old[n-1]
	*h = old[:n-1]
	return ev
}
