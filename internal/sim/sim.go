package sim

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// DriverFactory constructs a node.Driver instance on initial startup and after
// every simulated crash/restart using recovered durable state.
type DriverFactory func(id raft.NodeID, peers []raft.NodeID, rng *rand.Rand, hs raft.HardState, log []raft.Entry) node.Driver

// InvariantChecker is invoked after each simulation step to verify safety
// invariants (docs/design.md §10, docs/invariants.md).
type InvariantChecker func(s *Simulator) []string

// SimConfig configures a single deterministic simulation run.
type SimConfig struct {
	Seed         int64
	Nodes        []raft.NodeID
	TickInterval uint64
	Network      NetConfig
	Disk         DiskConfig
	Factory      DriverFactory
	Observer     Observer
	Checker      InvariantChecker
}

type simNode struct {
	id          raft.NodeID
	alive       bool
	incarnation uint64
	driver      node.Driver
	disk        *FakeDisk
	rng         *rand.Rand
}

// Simulator executes a single-threaded, deterministic discrete-event
// simulation driving nodes exclusively through the internal/node.Driver
// interface.
type Simulator struct {
	cfg        SimConfig
	nodeIDs    []raft.NodeID
	nodes      map[raft.NodeID]*simNode
	rng        *RNGStreams
	queue      *EventQueue
	net        *Network
	trace      *Trace
	violations []string
}

// NewSimulator initializes a deterministic simulator from cfg.
func NewSimulator(cfg SimConfig) *Simulator {
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 1
	}
	if cfg.Factory == nil {
		cfg.Factory = EchoDriverFactory
	}

	sortedIDs := sortedUniqueNodeIDs(cfg.Nodes)
	streams := NewRNGStreams(cfg.Seed, sortedIDs)

	s := &Simulator{
		cfg:     cfg,
		nodeIDs: sortedIDs,
		nodes:   make(map[raft.NodeID]*simNode, len(sortedIDs)),
		rng:     streams,
		queue:   NewEventQueue(),
		net:     NewNetwork(cfg.Network, streams.Network),
		trace:   &Trace{},
	}

	for _, id := range sortedIDs {
		nodeRootRNG := streams.Node(id)
		diskRNG := rand.New(rand.NewSource(nodeRootRNG.Int63()))
		driverRNG := rand.New(rand.NewSource(nodeRootRNG.Int63()))

		disk := NewFakeDisk(cfg.Disk, diskRNG)
		hs, log := disk.Recover()
		drv := cfg.Factory(id, s.peersFor(id), driverRNG, hs, log)

		s.nodes[id] = &simNode{
			id:          id,
			alive:       true,
			incarnation: 1,
			driver:      drv,
			disk:        disk,
			rng:         nodeRootRNG,
		}
		s.queue.Schedule(cfg.TickInterval, Event{
			Kind:        EventTick,
			Node:        id,
			Incarnation: 1,
		})
	}

	return s
}

// ScenarioRNG returns the isolated deterministic PRNG stream reserved for
// scenario generation.
func (s *Simulator) ScenarioRNG() *rand.Rand {
	return s.rng.Scenario
}

// ScheduleEvent enqueues an arbitrary discrete event at tick, defensively
// cloning mutable slices so later caller mutations cannot affect queued events.
func (s *Simulator) ScheduleEvent(tick uint64, ev Event) uint64 {
	ev.Msg = cloneMessage(ev.Msg)
	ev.ClientReq.Cmd = cloneBytes(ev.ClientReq.Cmd)
	ev.NetChange.GroupA = slices.Clone(ev.NetChange.GroupA)
	ev.NetChange.GroupB = slices.Clone(ev.NetChange.GroupB)
	return s.queue.Schedule(tick, ev)
}

// ScheduleClientReq enqueues a client request targeting nodeID at tick.
func (s *Simulator) ScheduleClientReq(tick uint64, target raft.NodeID, req node.ClientReq) uint64 {
	return s.queue.Schedule(tick, Event{
		Kind:      EventClientReq,
		Node:      target,
		ClientReq: node.ClientReq{ReqID: req.ReqID, Cmd: cloneBytes(req.Cmd)},
	})
}

// ScheduleCrash enqueues a crash event for target at tick.
func (s *Simulator) ScheduleCrash(tick uint64, target raft.NodeID) uint64 {
	return s.queue.Schedule(tick, Event{
		Kind: EventCrash,
		Node: target,
	})
}

// ScheduleRestart enqueues a restart event for target at tick.
func (s *Simulator) ScheduleRestart(tick uint64, target raft.NodeID) uint64 {
	return s.queue.Schedule(tick, Event{
		Kind: EventRestart,
		Node: target,
	})
}

// ScheduleNetChange enqueues a network topology or fault change at tick.
func (s *Simulator) ScheduleNetChange(tick uint64, change NetChange) uint64 {
	change.GroupA = slices.Clone(change.GroupA)
	change.GroupB = slices.Clone(change.GroupB)
	return s.queue.Schedule(tick, Event{
		Kind:      EventNetChange,
		NetChange: change,
	})
}

// RunUntil drives the discrete-event loop up to and including maxTick.
// It may be called repeatedly with non-decreasing maxTick values.
func (s *Simulator) RunUntil(maxTick uint64) {
	for {
		tick, ok := s.queue.PeekTick()
		if !ok || tick > maxTick {
			break
		}
		ev, _ := s.queue.Pop()
		s.step(ev)
		if s.cfg.Checker != nil {
			if vs := s.cfg.Checker(s); len(vs) > 0 {
				s.violations = append(s.violations, vs...)
			}
		}
	}
}

// Trace returns the recorded deterministic event and action trace.
func (s *Simulator) Trace() *Trace {
	return s.trace
}

// Violations returns all invariant violations reported by the checker.
func (s *Simulator) Violations() []string {
	return s.violations
}

// CurrentTick returns the simulator's current logical tick.
func (s *Simulator) CurrentTick() uint64 {
	return s.queue.CurrentTick()
}

// NodeAlive reports whether node id is currently running.
func (s *Simulator) NodeAlive(id raft.NodeID) bool {
	n, ok := s.nodes[id]
	return ok && n.alive
}

// NodeDurableState returns a copy of node id's durable disk state.
func (s *Simulator) NodeDurableState(id raft.NodeID) (raft.HardState, []raft.Entry) {
	n, ok := s.nodes[id]
	if !ok {
		return raft.HardState{}, nil
	}
	return n.disk.Recover()
}

func (s *Simulator) step(ev Event) {
	switch ev.Kind {
	case EventTick:
		n, ok := s.nodes[ev.Node]
		if !ok || !n.alive || ev.Incarnation != n.incarnation {
			return
		}
		s.record(TraceEvent{
			Tick: ev.Tick,
			Seq:  ev.Seq,
			Kind: "tick",
			Node: n.id,
		})
		if ev.Tick <= math.MaxUint64-s.cfg.TickInterval {
			s.queue.Schedule(ev.Tick+s.cfg.TickInterval, Event{
				Kind:        EventTick,
				Node:        n.id,
				Incarnation: n.incarnation,
			})
		}
		actions := n.driver.OnTick()
		s.execActions(ev.Tick, ev.Seq, n, actions)

	case EventDelivery:
		n, ok := s.nodes[ev.Node]
		if !ok || !n.alive {
			reason := "dropped:crashed"
			if !ok {
				reason = "dropped:unknown_node"
			}
			s.record(TraceEvent{
				Tick:    ev.Tick,
				Seq:     ev.Seq,
				Kind:    "deliver",
				Node:    ev.Node,
				From:    ev.Msg.From,
				To:      ev.Msg.To,
				MsgType: ev.Msg.Type,
				Term:    ev.Msg.Term,
				Detail:  reason,
			})
			return
		}
		s.record(TraceEvent{
			Tick:    ev.Tick,
			Seq:     ev.Seq,
			Kind:    "deliver",
			Node:    n.id,
			From:    ev.Msg.From,
			To:      ev.Msg.To,
			MsgType: ev.Msg.Type,
			Term:    ev.Msg.Term,
		})
		actions := n.driver.OnMessage(ev.Msg)
		s.execActions(ev.Tick, ev.Seq, n, actions)

	case EventCrash:
		n, ok := s.nodes[ev.Node]
		if !ok {
			return
		}
		if !n.alive {
			s.record(TraceEvent{
				Tick:   ev.Tick,
				Seq:    ev.Seq,
				Kind:   "crash",
				Node:   n.id,
				Detail: "already_crashed",
			})
			return
		}
		n.alive = false
		n.incarnation++
		n.driver = nil
		n.disk.Crash()
		s.record(TraceEvent{
			Tick: ev.Tick,
			Seq:  ev.Seq,
			Kind: "crash",
			Node: n.id,
		})

	case EventRestart:
		n, ok := s.nodes[ev.Node]
		if !ok {
			return
		}
		if n.alive {
			s.record(TraceEvent{
				Tick:   ev.Tick,
				Seq:    ev.Seq,
				Kind:   "restart",
				Node:   n.id,
				Detail: "already_alive",
			})
			return
		}
		hs, log := n.disk.Recover()
		n.alive = true
		n.incarnation++
		driverRNG := rand.New(rand.NewSource(n.rng.Int63()))
		n.driver = s.cfg.Factory(n.id, s.peersFor(n.id), driverRNG, hs, log)
		s.record(TraceEvent{
			Tick:   ev.Tick,
			Seq:    ev.Seq,
			Kind:   "restart",
			Node:   n.id,
			Term:   hs.Term,
			Detail: fmt.Sprintf("log_len=%d", len(log)),
		})
		if ev.Tick <= math.MaxUint64-s.cfg.TickInterval {
			s.queue.Schedule(ev.Tick+s.cfg.TickInterval, Event{
				Kind:        EventTick,
				Node:        n.id,
				Incarnation: n.incarnation,
			})
		}

	case EventNetChange:
		s.net.ApplyChange(ev.NetChange)
		s.record(TraceEvent{
			Tick:   ev.Tick,
			Seq:    ev.Seq,
			Kind:   "net_change",
			Detail: formatNetChange(ev.NetChange),
		})

	case EventClientReq:
		n, ok := s.nodes[ev.Node]
		if !ok || !n.alive {
			reason := "dropped:crashed"
			if !ok {
				reason = "dropped:unknown_node"
			}
			s.record(TraceEvent{
				Tick:   ev.Tick,
				Seq:    ev.Seq,
				Kind:   "client_req",
				Node:   ev.Node,
				ReqID:  ev.ClientReq.ReqID,
				Detail: reason,
			})
			return
		}
		s.record(TraceEvent{
			Tick:   ev.Tick,
			Seq:    ev.Seq,
			Kind:   "client_req",
			Node:   n.id,
			ReqID:  ev.ClientReq.ReqID,
			Detail: "cmd=" + formatCmd(ev.ClientReq.Cmd),
		})
		actions := n.driver.OnClientReq(ev.ClientReq)
		s.execActions(ev.Tick, ev.Seq, n, actions)

	case EventFsyncDone:
		n, ok := s.nodes[ev.Node]
		if !ok || !n.alive || ev.Incarnation != n.incarnation {
			s.record(TraceEvent{
				Tick:    ev.Tick,
				Seq:     ev.Seq,
				Kind:    "fsync_stale",
				Node:    ev.Node,
				BatchID: ev.BatchID,
				Detail:  "stale_incarnation",
			})
			return
		}
		if !n.disk.CompleteFsync(ev.BatchID) {
			s.record(TraceEvent{
				Tick:    ev.Tick,
				Seq:     ev.Seq,
				Kind:    "fsync_stale",
				Node:    n.id,
				BatchID: ev.BatchID,
				Detail:  "batch_discarded",
			})
			return
		}
		s.record(TraceEvent{
			Tick:    ev.Tick,
			Seq:     ev.Seq,
			Kind:    "fsync_done",
			Node:    n.id,
			BatchID: ev.BatchID,
		})
		actions := n.driver.OnFsyncDone(ev.BatchID)
		s.execActions(ev.Tick, ev.Seq, n, actions)
	}
}

func (s *Simulator) execActions(tick, seq uint64, n *simNode, initial []node.Action) {
	queue := append([]node.Action(nil), initial...)
	for len(queue) > 0 {
		act := queue[0]
		queue = queue[1:]

		switch a := act.(type) {
		case node.Persist:
			doneTick := n.disk.Write(tick, a)
			s.queue.Schedule(doneTick, Event{
				Kind:        EventFsyncDone,
				Node:        n.id,
				Incarnation: n.incarnation,
				BatchID:     a.BatchID,
			})
			s.record(TraceEvent{
				Tick:    tick,
				Seq:     seq,
				Kind:    "action_persist",
				Node:    n.id,
				BatchID: a.BatchID,
				Term:    a.HS.Term,
				Detail:  fmt.Sprintf("entries=%d done_at=%d", len(a.Entries), doneTick),
			})

		case node.Send:
			msg := a.Msg
			if msg.From == 0 {
				msg.From = n.id
			}
			if a.To != 0 {
				msg.To = a.To
			}
			deliveries, dropReason := s.net.Send(tick, msg)
			if dropReason != "" {
				s.record(TraceEvent{
					Tick:    tick,
					Seq:     seq,
					Kind:    "action_send",
					Node:    n.id,
					BatchID: a.BatchID,
					From:    msg.From,
					To:      msg.To,
					MsgType: msg.Type,
					Term:    msg.Term,
					Detail:  "dropped:" + dropReason,
				})
				continue
			}

			ticks := make([]string, 0, len(deliveries))
			for _, del := range deliveries {
				s.queue.Schedule(del.DeliverTick, Event{
					Kind: EventDelivery,
					Node: del.Msg.To,
					Msg:  del.Msg,
				})
				ticks = append(ticks, fmt.Sprintf("%d", del.DeliverTick))
			}
			s.record(TraceEvent{
				Tick:    tick,
				Seq:     seq,
				Kind:    "action_send",
				Node:    n.id,
				BatchID: a.BatchID,
				From:    msg.From,
				To:      msg.To,
				MsgType: msg.Type,
				Term:    msg.Term,
				Detail:  "scheduled@" + strings.Join(ticks, ","),
			})

		case node.Apply:
			s.record(TraceEvent{
				Tick:   tick,
				Seq:    seq,
				Kind:   "action_apply",
				Node:   n.id,
				Index:  a.Index,
				Detail: "cmd=" + formatCmd(a.Cmd),
			})
			more := n.driver.OnApplyDone(node.ApplyResult{
				Index: a.Index,
				Value: cloneBytes(a.Cmd),
				Found: true,
			})
			if len(more) > 0 {
				queue = append(queue, more...)
			}

		case node.Reply:
			detail := fmt.Sprintf("found=%t", a.Result.Found)
			if a.Result.LeaderHint != 0 {
				detail += fmt.Sprintf(",leader=%d", a.Result.LeaderHint)
			}
			if a.Result.Err != nil {
				detail += fmt.Sprintf(",err=%s", a.Result.Err.Error())
			}
			s.record(TraceEvent{
				Tick:   tick,
				Seq:    seq,
				Kind:   "action_reply",
				Node:   n.id,
				ReqID:  a.ReqID,
				Index:  a.Result.Index,
				Detail: detail,
			})
		}
	}
}

func (s *Simulator) record(ev TraceEvent) {
	s.trace.Record(ev)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTraceEvent(ev)
	}
}

func (s *Simulator) peersFor(self raft.NodeID) []raft.NodeID {
	peers := make([]raft.NodeID, 0, len(s.nodeIDs))
	for _, id := range s.nodeIDs {
		if id != self {
			peers = append(peers, id)
		}
	}
	return peers
}

func formatNetChange(c NetChange) string {
	switch c.Kind {
	case NetChangePartition:
		return fmt.Sprintf("partition(%v|%v)", c.GroupA, c.GroupB)
	case NetChangeHeal:
		return "heal"
	case NetChangeLinkBlock:
		return fmt.Sprintf("link(%d->%d,blocked=%t)", c.From, c.To, c.Blocked)
	case NetChangeNodeDelay:
		return fmt.Sprintf("delay(node=%d,mult=%d)", c.Node, c.DelayMultiplier)
	default:
		return "unknown"
	}
}
