package sim

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

func runStandardScenario(seed int64) []byte {
	s := NewSimulator(SimConfig{
		Seed:         seed,
		Nodes:        []raft.NodeID{1, 2, 3},
		TickInterval: 1,
		Network: NetConfig{
			MinDelayTicks: 1,
			MaxDelayTicks: 4,
			DropProb:      0.10,
			DupProb:       0.05,
		},
		Disk: DiskConfig{
			MinFsyncTicks: 1,
			MaxFsyncTicks: 3,
		},
	})

	// Guarantee at least one client request completes before faults begin.
	s.ScheduleClientReq(2, 1, node.ClientReq{
		ReqID: 1,
		Cmd:   []byte("set:init=ok"),
	})

	// Use the scenario RNG stream to vary additional client request timing and targets.
	scRNG := s.ScenarioRNG()
	for reqID := uint64(2); reqID <= 6; reqID++ {
		tick := uint64(3 + scRNG.Intn(48))
		target := raft.NodeID(1 + scRNG.Intn(3))
		s.ScheduleClientReq(tick, target, node.ClientReq{
			ReqID: reqID,
			Cmd:   []byte(fmt.Sprintf("set:k%d=v%d", reqID, scRNG.Intn(1000))),
		})
	}

	// Exercise partition, grey failure, heal, crash, and restart.
	s.ScheduleNetChange(12, NetChange{
		Kind:   NetChangePartition,
		GroupA: []raft.NodeID{1},
		GroupB: []raft.NodeID{2, 3},
	})
	s.ScheduleNetChange(22, NetChange{
		Kind:            NetChangeNodeDelay,
		Node:            3,
		DelayMultiplier: 5,
	})
	s.ScheduleCrash(28, 2)
	s.ScheduleNetChange(32, NetChange{Kind: NetChangeHeal})
	s.ScheduleRestart(38, 2)

	s.RunUntil(70)
	return s.Trace().Bytes()
}

func TestDeterminismSameSeedIdenticalLog(t *testing.T) {
	seeds := []int64{1, 42, 987654321}
	for _, seed := range seeds {
		logA := runStandardScenario(seed)
		logB := runStandardScenario(seed)

		if len(logA) == 0 {
			t.Fatalf("seed %d produced an empty event log", seed)
		}
		if !bytes.Equal(logA, logB) {
			t.Fatalf("seed %d produced non-deterministic event logs:\n--- run A ---\n%s\n--- run B ---\n%s", seed, logA, logB)
		}

		// Verify all core event and action kinds were exercised.
		required := []string{
			"kind=tick",
			"kind=deliver",
			"kind=crash",
			"kind=restart",
			"kind=net_change",
			"kind=client_req",
			"kind=fsync_done",
			"kind=action_persist",
			"kind=action_send",
			"kind=action_apply",
			"kind=action_reply",
		}
		for _, needle := range required {
			if !bytes.Contains(logA, []byte(needle)) {
				t.Errorf("seed %d trace missing expected marker %q", seed, needle)
			}
		}
	}
}

func TestDeterminismDifferentSeedsProduceDifferentLogs(t *testing.T) {
	seeds := []int64{1, 2, 42, 43}
	logs := make([][]byte, len(seeds))
	for i, seed := range seeds {
		logs[i] = runStandardScenario(seed)
		if len(logs[i]) == 0 {
			t.Fatalf("seed %d produced an empty event log", seed)
		}
	}

	for i := 0; i < len(seeds); i++ {
		for j := i + 1; j < len(seeds); j++ {
			if bytes.Equal(logs[i], logs[j]) {
				t.Fatalf("distinct seeds %d and %d produced identical event logs", seeds[i], seeds[j])
			}
		}
	}
}

func TestCrashBeforeFsyncDiscardsVolatileBatch(t *testing.T) {
	s := NewSimulator(SimConfig{
		Seed:         7,
		Nodes:        []raft.NodeID{1},
		TickInterval: 100, // keep ticks out of the way for this focused test
		Disk: DiskConfig{
			MinFsyncTicks: 5,
			MaxFsyncTicks: 5,
		},
	})

	// Incarnation 1 writes batch 1 at tick 1 (scheduled fsync at tick 6).
	s.ScheduleClientReq(1, 1, node.ClientReq{ReqID: 101, Cmd: []byte("lost-before-fsync")})
	// Crash before fsync completes; volatile batch 1 is lost.
	s.ScheduleCrash(3, 1)
	// Restart at tick 4; fresh driver also starts BatchID numbering at 1.
	s.ScheduleRestart(4, 1)
	// Incarnation 2 writes its own batch 1 at tick 5 (scheduled fsync at tick 10).
	s.ScheduleClientReq(5, 1, node.ClientReq{ReqID: 102, Cmd: []byte("durable-after-restart")})

	// Run through tick 7: stale fsync from incarnation 1 at tick 6 must NOT
	// complete incarnation 2's batch 1 prematurely.
	s.RunUntil(7)

	_, logAt7 := s.NodeDurableState(1)
	if len(logAt7) != 0 {
		t.Fatalf("expected 0 durable entries at tick 7 before incarnation 2 fsync, got %d", len(logAt7))
	}

	sawStale := false
	for _, ev := range s.Trace().Events {
		if ev.Kind == "fsync_stale" && ev.Tick == 6 && ev.Node == 1 && ev.BatchID == 1 {
			sawStale = true
		}
	}
	if !sawStale {
		t.Fatalf("expected stale fsync_done at tick 6 to be discarded; trace:\n%s", s.Trace().String())
	}

	// Run through tick 12: incarnation 2's batch 1 completes at tick 10.
	s.RunUntil(12)

	_, logAt12 := s.NodeDurableState(1)
	if len(logAt12) != 1 {
		t.Fatalf("expected 1 durable entry at tick 12, got %d", len(logAt12))
	}
	if string(logAt12[0].Cmd) != "durable-after-restart" {
		t.Fatalf("unexpected durable entry cmd: got %q, want %q", logAt12[0].Cmd, "durable-after-restart")
	}
}

func TestORD1SendAfterFsyncInTrace(t *testing.T) {
	s := NewSimulator(SimConfig{
		Seed:         101,
		Nodes:        []raft.NodeID{1, 2, 3},
		TickInterval: 1,
		Network: NetConfig{
			MinDelayTicks: 1,
			MaxDelayTicks: 3,
			DropProb:      0.05,
		},
		Disk: DiskConfig{
			MinFsyncTicks: 1,
			MaxFsyncTicks: 4,
		},
	})

	s.ScheduleClientReq(2, 1, node.ClientReq{ReqID: 1, Cmd: []byte("a")})
	s.ScheduleClientReq(5, 2, node.ClientReq{ReqID: 2, Cmd: []byte("b")})
	s.ScheduleCrash(10, 2)
	s.ScheduleRestart(16, 2)
	s.ScheduleClientReq(20, 3, node.ClientReq{ReqID: 3, Cmd: []byte("c")})
	s.RunUntil(50)

	type batchKey struct {
		node    raft.NodeID
		batchID node.BatchID
	}
	fsynced := make(map[batchKey]bool)
	sendCount := 0

	for _, ev := range s.Trace().Events {
		switch ev.Kind {
		case "crash":
			for k := range fsynced {
				if k.node == ev.Node {
					delete(fsynced, k)
				}
			}
		case "fsync_done":
			fsynced[batchKey{node: ev.Node, batchID: ev.BatchID}] = true
		case "action_send":
			sendCount++
			if ev.BatchID != 0 && !fsynced[batchKey{node: ev.Node, batchID: ev.BatchID}] {
				t.Fatalf("ORD-1 violation: action_send at tick=%d node=%d batch=%d before fsync_done", ev.Tick, ev.Node, ev.BatchID)
			}
		}
	}

	if sendCount == 0 {
		t.Fatal("expected at least one action_send event in trace")
	}
}

func TestIncrementalRunUntilMatchesSingleRun(t *testing.T) {
	makeSim := func() *Simulator {
		s := NewSimulator(SimConfig{
			Seed:         55,
			Nodes:        []raft.NodeID{1, 2, 3},
			TickInterval: 1,
			Network: NetConfig{
				MinDelayTicks: 1,
				MaxDelayTicks: 3,
			},
			Disk: DiskConfig{
				MinFsyncTicks: 1,
				MaxFsyncTicks: 2,
			},
		})
		s.ScheduleClientReq(3, 1, node.ClientReq{ReqID: 1, Cmd: []byte("x")})
		s.ScheduleCrash(15, 2)
		s.ScheduleRestart(22, 2)
		s.ScheduleClientReq(30, 3, node.ClientReq{ReqID: 2, Cmd: []byte("y")})
		return s
	}

	single := makeSim()
	single.RunUntil(45)

	inc := makeSim()
	inc.RunUntil(10)
	inc.RunUntil(25)
	inc.RunUntil(45)

	if !bytes.Equal(single.Trace().Bytes(), inc.Trace().Bytes()) {
		t.Fatalf("incremental RunUntil diverged from single RunUntil")
	}
}

func TestZeroTickRunAndEmptyCluster(t *testing.T) {
	empty := NewSimulator(SimConfig{Seed: 1})
	empty.RunUntil(10)
	if len(empty.Trace().Events) != 0 {
		t.Fatalf("expected 0 events for empty cluster, got %d", len(empty.Trace().Events))
	}

	zero := NewSimulator(SimConfig{
		Seed:         1,
		Nodes:        []raft.NodeID{1, 2},
		TickInterval: 1,
	})
	zero.RunUntil(0)
	if len(zero.Trace().Events) != 0 {
		t.Fatalf("expected 0 events for RunUntil(0) with TickInterval=1, got %d", len(zero.Trace().Events))
	}
}

type recordingObserver struct {
	events []TraceEvent
}

func (o *recordingObserver) OnTraceEvent(ev TraceEvent) {
	o.events = append(o.events, ev)
}

func TestObserverAndCheckerHooks(t *testing.T) {
	obs := &recordingObserver{}
	checkerCalls := 0
	s := NewSimulator(SimConfig{
		Seed:         17,
		Nodes:        []raft.NodeID{1, 2},
		TickInterval: 1,
		Observer:     obs,
		Checker: func(sim *Simulator) []string {
			checkerCalls++
			if checkerCalls == 3 {
				return []string{"synthetic-violation"}
			}
			return nil
		},
	})

	s.RunUntil(5)

	if len(obs.events) == 0 {
		t.Fatal("expected observer to capture trace events")
	}
	if len(obs.events) != len(s.Trace().Events) {
		t.Fatalf("observer count %d != trace count %d", len(obs.events), len(s.Trace().Events))
	}
	for i := range obs.events {
		if obs.events[i] != s.Trace().Events[i] {
			t.Fatalf("observer event %d mismatch: got %+v, want %+v", i, obs.events[i], s.Trace().Events[i])
		}
	}
	if checkerCalls == 0 {
		t.Fatal("expected checker to be invoked on each simulation step")
	}
	if vs := s.Violations(); len(vs) != 1 || vs[0] != "synthetic-violation" {
		t.Fatalf("unexpected checker violations: %v", vs)
	}
}

type chainDriver struct {
	id         raft.NodeID
	gotCmd     string
	gotMessage bool
}

func (d *chainDriver) OnTick() []node.Action { return nil }

func (d *chainDriver) OnMessage(m raft.Message) []node.Action {
	d.gotMessage = true
	return nil
}

func (d *chainDriver) OnClientReq(req node.ClientReq) []node.Action {
	d.gotCmd = string(req.Cmd)
	return []node.Action{
		node.Apply{Index: 1, Cmd: req.Cmd},
	}
}

func (d *chainDriver) OnFsyncDone(id node.BatchID) []node.Action {
	// Deliberately set Send.To = 2 while Msg.To = 3 to confirm Send.To routes traffic.
	return []node.Action{
		node.Send{
			BatchID: id,
			To:      2,
			Msg: raft.Message{
				Type: raft.MsgHeartbeat,
				From: d.id,
				To:   3,
				Term: 1,
			},
		},
	}
}

func (d *chainDriver) OnApplyDone(res node.ApplyResult) []node.Action {
	return []node.Action{
		node.Persist{
			BatchID: 1,
			HS:      raft.HardState{Term: 1},
		},
		node.Reply{
			ReqID:  1,
			Result: node.Result{Index: res.Index, Value: res.Value, Found: res.Found},
		},
	}
}

func TestScheduleEventDefensiveCloningAndActionChain(t *testing.T) {
	drivers := make(map[raft.NodeID]*chainDriver)
	s := NewSimulator(SimConfig{
		Seed:         9,
		Nodes:        []raft.NodeID{1, 2},
		TickInterval: 100,
		Network:      NetConfig{MinDelayTicks: 1, MaxDelayTicks: 1},
		Disk:         DiskConfig{MinFsyncTicks: 1, MaxFsyncTicks: 1},
		Factory: func(id raft.NodeID, peers []raft.NodeID, rng *rand.Rand, hs raft.HardState, log []raft.Entry) node.Driver {
			d := &chainDriver{id: id}
			drivers[id] = d
			return d
		},
	})

	cmd := []byte("original")
	s.ScheduleEvent(1, Event{
		Kind:      EventClientReq,
		Node:      1,
		ClientReq: node.ClientReq{ReqID: 1, Cmd: cmd},
	})
	// Mutate caller's slice after scheduling; simulator must deliver original bytes.
	copy(cmd, "mutated!")

	// Target an unknown node ID to confirm trace distinguishes unknown_node from crashed.
	s.ScheduleClientReq(2, 99, node.ClientReq{ReqID: 2, Cmd: []byte("ghost")})

	s.RunUntil(10)

	if drivers[1].gotCmd != "original" {
		t.Fatalf("ScheduleEvent did not clone ClientReq.Cmd: got %q, want %q", drivers[1].gotCmd, "original")
	}
	if !drivers[2].gotMessage {
		t.Fatal("expected chained Apply -> OnApplyDone -> Persist -> fsyncDone -> Send(To: 2) to deliver to node 2")
	}

	sawUnknown := false
	for _, ev := range s.Trace().Events {
		if ev.Kind == "client_req" && ev.Node == 99 && ev.Detail == "dropped:unknown_node" {
			sawUnknown = true
		}
	}
	if !sawUnknown {
		t.Fatalf("expected unknown node drop detail in trace:\n%s", s.Trace().String())
	}
}
