package sim

import (
	"math"
	"math/rand"
	"testing"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

func TestEventQueueOrderingAndTieBreak(t *testing.T) {
	q := NewEventQueue()
	if _, ok := q.Pop(); ok {
		t.Fatal("expected Pop on empty queue to return false")
	}
	if _, ok := q.PeekTick(); ok {
		t.Fatal("expected PeekTick on empty queue to return false")
	}

	s1 := q.Schedule(10, Event{Kind: EventTick, Node: 1})
	s2 := q.Schedule(5, Event{Kind: EventTick, Node: 2})
	s3 := q.Schedule(5, Event{Kind: EventClientReq, Node: 3})
	s4 := q.Schedule(5, Event{Kind: EventCrash, Node: 1})
	s5 := q.Schedule(10, Event{Kind: EventRestart, Node: 1})

	if q.Len() != 5 {
		t.Fatalf("expected queue length 5, got %d", q.Len())
	}

	wantOrder := []struct {
		tick uint64
		seq  uint64
	}{
		{5, s2},
		{5, s3},
		{5, s4},
		{10, s1},
		{10, s5},
	}

	for i, want := range wantOrder {
		peekTick, ok := q.PeekTick()
		if !ok || peekTick != want.tick {
			t.Fatalf("step %d: PeekTick got (%d, %t), want (%d, true)", i, peekTick, ok, want.tick)
		}
		ev, ok := q.Pop()
		if !ok {
			t.Fatalf("step %d: unexpected empty queue", i)
		}
		if ev.Tick != want.tick || ev.Seq != want.seq {
			t.Fatalf("step %d: got (tick=%d, seq=%d), want (tick=%d, seq=%d)", i, ev.Tick, ev.Seq, want.tick, want.seq)
		}
		if q.CurrentTick() != want.tick {
			t.Fatalf("step %d: CurrentTick got %d, want %d", i, q.CurrentTick(), want.tick)
		}
	}
}

func TestEventQueuePanicsOnPastSchedule(t *testing.T) {
	q := NewEventQueue()
	q.Schedule(10, Event{Kind: EventTick, Node: 1})
	if _, ok := q.Pop(); !ok {
		t.Fatal("expected to pop scheduled event")
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic when scheduling event before CurrentTick")
		}
	}()
	q.Schedule(9, Event{Kind: EventTick, Node: 1})
}

func TestRNGStreamsFixedOrderAndIsolation(t *testing.T) {
	a := NewRNGStreams(1234, []raft.NodeID{3, 1, 2, 1})
	b := NewRNGStreams(1234, []raft.NodeID{1, 2, 3})

	// Consume heavily from a.Network and a.Node(1); a.Node(2) and a.Scenario
	// must remain identical to b.Node(2) and b.Scenario.
	for i := 0; i < 100; i++ {
		_ = a.Network.Int63()
		_ = a.Node(1).Int63()
	}

	for i := 0; i < 10; i++ {
		if got, want := a.Node(2).Int63(), b.Node(2).Int63(); got != want {
			t.Fatalf("node 2 stream diverged at draw %d: got %d, want %d", i, got, want)
		}
		if got, want := a.Scenario.Int63(), b.Scenario.Int63(); got != want {
			t.Fatalf("scenario stream diverged at draw %d: got %d, want %d", i, got, want)
		}
	}

	other := NewRNGStreams(1235, []raft.NodeID{1, 2, 3})
	if b.Network.Int63() == other.Network.Int63() {
		t.Fatal("different master seeds produced identical network RNG draw")
	}
}

func TestFakeDiskDurabilityCrashAndTailOverwrite(t *testing.T) {
	disk := NewFakeDisk(DiskConfig{MinFsyncTicks: 2, MaxFsyncTicks: 2}, rand.New(rand.NewSource(1)))

	// Batch 1 written at tick 1 -> completes at tick 3.
	done1 := disk.Write(1, node.Persist{
		BatchID: 1,
		HS:      raft.HardState{Term: 1, Vote: 1},
		Entries: []raft.Entry{
			{Term: 1, Index: 1, Cmd: []byte("e1")},
			{Term: 1, Index: 2, Cmd: []byte("e2")},
		},
	})
	if done1 != 3 {
		t.Fatalf("expected batch 1 fsync at tick 3, got %d", done1)
	}
	// Batch 2 written at tick 2 -> FIFO behind batch 1 -> completes at tick 5.
	done2 := disk.Write(2, node.Persist{
		BatchID: 2,
		HS:      raft.HardState{Term: 2, Vote: 2},
		Entries: []raft.Entry{
			{Term: 2, Index: 3, Cmd: []byte("unfsynced")},
		},
	})
	if done2 != 5 {
		t.Fatalf("expected FIFO batch 2 fsync at tick 5, got %d", done2)
	}

	// Before fsync, durable state must still be empty.
	hs, log := disk.Recover()
	if hs.Term != 0 || len(log) != 0 {
		t.Fatalf("expected empty durable state before fsync, got hs=%+v log=%v", hs, log)
	}

	// Complete batch 1, then crash before batch 2 completes.
	if !disk.CompleteFsync(1) {
		t.Fatal("expected CompleteFsync(1) to succeed")
	}
	disk.Crash()
	if disk.PendingCount() != 0 {
		t.Fatalf("expected 0 pending batches after crash, got %d", disk.PendingCount())
	}
	if disk.CompleteFsync(2) {
		t.Fatal("expected stale CompleteFsync(2) after crash to return false")
	}

	hs, log = disk.Recover()
	if hs.Term != 1 || hs.Vote != 1 || len(log) != 2 {
		t.Fatalf("unexpected recovered state after crash: hs=%+v log=%+v", hs, log)
	}

	// Mutating recovered log must not corrupt internal durable state.
	log[0].Cmd[0] = 'X'
	_, logAgain := disk.Recover()
	if string(logAgain[0].Cmd) != "e1" {
		t.Fatalf("Recover did not deep-copy entry Cmd: got %q", logAgain[0].Cmd)
	}

	// Overwriting index 2 must truncate the previous index 2 entry (docs/design.md §8).
	disk.Write(10, node.Persist{
		BatchID: 3,
		HS:      raft.HardState{Term: 3, Vote: 2},
		Entries: []raft.Entry{
			{Term: 3, Index: 2, Cmd: []byte("e2-new")},
		},
	})
	if !disk.CompleteFsync(3) {
		t.Fatal("expected CompleteFsync(3) to succeed")
	}

	hs, log = disk.Recover()
	if hs.Term != 3 || len(log) != 2 || log[1].Term != 3 || string(log[1].Cmd) != "e2-new" {
		t.Fatalf("unexpected durable log after tail overwrite: hs=%+v log=%+v", hs, log)
	}
}

func TestNetworkPartitionHealDropDupGreyFailure(t *testing.T) {
	net := NewNetwork(NetConfig{MinDelayTicks: 2, MaxDelayTicks: 2}, rand.New(rand.NewSource(9)))
	msg := raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}

	// Baseline delivery at tick 10 + 2 = 12.
	dels, reason := net.Send(10, msg)
	if reason != "" || len(dels) != 1 || dels[0].DeliverTick != 12 {
		t.Fatalf("baseline Send got (%+v, %q), want 1 delivery at tick 12", dels, reason)
	}

	// Grey failure on node 2 (5x multiplier) -> delay 2*5 = 10 -> tick 20.
	net.ApplyChange(NetChange{Kind: NetChangeNodeDelay, Node: 2, DelayMultiplier: 5})
	dels, reason = net.Send(10, msg)
	if reason != "" || len(dels) != 1 || dels[0].DeliverTick != 20 {
		t.Fatalf("grey-failure Send got (%+v, %q), want 1 delivery at tick 20", dels, reason)
	}

	// Partition isolates 1 from 2 in both directions.
	net.ApplyChange(NetChange{
		Kind:   NetChangePartition,
		GroupA: []raft.NodeID{1},
		GroupB: []raft.NodeID{2},
	})
	if _, reason = net.Send(10, msg); reason != "partition" {
		t.Fatalf("expected partition drop for 1->2, got %q", reason)
	}
	rev := raft.Message{Type: raft.MsgHeartbeatResp, From: 2, To: 1, Term: 1}
	if _, reason = net.Send(10, rev); reason != "partition" {
		t.Fatalf("expected partition drop for 2->1, got %q", reason)
	}

	// Heal clears both partitions and delay multipliers.
	net.ApplyChange(NetChange{Kind: NetChangeHeal})
	dels, reason = net.Send(10, msg)
	if reason != "" || len(dels) != 1 || dels[0].DeliverTick != 12 {
		t.Fatalf("post-heal Send got (%+v, %q), want 1 delivery at tick 12", dels, reason)
	}

	// 100% drop probability drops all messages.
	lossy := NewNetwork(NetConfig{MinDelayTicks: 1, MaxDelayTicks: 1, DropProb: 1.0}, rand.New(rand.NewSource(1)))
	if _, reason = lossy.Send(0, msg); reason != "drop" {
		t.Fatalf("expected drop on DropProb=1.0, got %q", reason)
	}

	// 100% duplicate probability produces two deliveries.
	duppy := NewNetwork(NetConfig{MinDelayTicks: 1, MaxDelayTicks: 1, DupProb: 1.0}, rand.New(rand.NewSource(1)))
	dels, reason = duppy.Send(0, msg)
	if reason != "" || len(dels) != 2 {
		t.Fatalf("expected 2 deliveries on DupProb=1.0, got (%+v, %q)", dels, reason)
	}

	// Directed link block isolates 1->2 without blocking 2->1.
	net.ApplyChange(NetChange{Kind: NetChangeLinkBlock, From: 1, To: 2, Blocked: true})
	if _, reason = net.Send(10, msg); reason != "partition" {
		t.Fatalf("expected partition on blocked link 1->2, got %q", reason)
	}
	if dels, reason = net.Send(10, rev); reason != "" || len(dels) != 1 {
		t.Fatalf("expected reverse link 2->1 to remain open, got (%+v, %q)", dels, reason)
	}
	net.ApplyChange(NetChange{Kind: NetChangeLinkBlock, From: 1, To: 2, Blocked: false})
	if dels, reason = net.Send(10, msg); reason != "" || len(dels) != 1 {
		t.Fatalf("expected unblocked link 1->2 to deliver, got (%+v, %q)", dels, reason)
	}
}

func TestFakeDiskPreservesHardStateOnEmptyBatchAndEnforcesFIFO(t *testing.T) {
	disk := NewFakeDisk(DiskConfig{MinFsyncTicks: 0, MaxFsyncTicks: 0}, rand.New(rand.NewSource(1)))

	// Batch 1 establishes HardState.
	done1 := disk.Write(5, node.Persist{
		BatchID: 1,
		HS:      raft.HardState{Term: 3, Vote: 1},
		Entries: []raft.Entry{{Term: 3, Index: 1, Cmd: []byte("a")}},
	})
	if done1 != 5 {
		t.Fatalf("expected 0-delay fsync at tick 5, got %d", done1)
	}
	if !disk.CompleteFsync(1) {
		t.Fatal("expected CompleteFsync(1) to succeed")
	}

	// Batch 2 persists only entries with zero HardState: durableHS must be preserved.
	done2 := disk.Write(5, node.Persist{
		BatchID: 2,
		Entries: []raft.Entry{{Term: 3, Index: 2, Cmd: []byte("b")}},
	})
	if done2 != 5 {
		t.Fatalf("expected 0-delay fsync at tick 5, got %d", done2)
	}
	if !disk.CompleteFsync(2) {
		t.Fatal("expected CompleteFsync(2) to succeed")
	}

	hs, log := disk.Recover()
	if hs.Term != 3 || hs.Vote != 1 || len(log) != 2 {
		t.Fatalf("empty HardState batch clobbered durable state: hs=%+v log=%+v", hs, log)
	}

	// Queue batches 3 and 4; out-of-order completion of 4 must be rejected.
	disk.Write(6, node.Persist{
		BatchID: 3,
		HS:      raft.HardState{Term: 4, Vote: 2},
		Entries: []raft.Entry{{Term: 4, Index: 3, Cmd: []byte("c")}},
	})
	disk.Write(6, node.Persist{
		BatchID: 4,
		HS:      raft.HardState{Term: 5, Vote: 3},
		Entries: []raft.Entry{{Term: 5, Index: 3, Cmd: []byte("d")}},
	})

	if disk.CompleteFsync(4) {
		t.Fatal("expected out-of-order CompleteFsync(4) before batch 3 to return false")
	}
	if disk.PendingCount() != 2 {
		t.Fatalf("expected 2 pending batches after rejected out-of-order fsync, got %d", disk.PendingCount())
	}
	if !disk.CompleteFsync(3) || !disk.CompleteFsync(4) {
		t.Fatal("expected FIFO CompleteFsync(3) then CompleteFsync(4) to succeed")
	}

	hs, log = disk.Recover()
	if hs.Term != 5 || hs.Vote != 3 || len(log) != 3 || string(log[2].Cmd) != "d" {
		t.Fatalf("unexpected durable state after FIFO completion: hs=%+v log=%+v", hs, log)
	}
}

func TestDelayOverflowAndExtremeRanges(t *testing.T) {
	rng := rand.New(rand.NewSource(77))
	net := NewNetwork(NetConfig{
		MinDelayTicks: 0,
		MaxDelayTicks: math.MaxUint64,
	}, rng)
	net.ApplyChange(NetChange{Kind: NetChangeNodeDelay, Node: 2, DelayMultiplier: math.MaxUint64})

	now := uint64(math.MaxUint64 - 5)
	dels, reason := net.Send(now, raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1})
	if reason != "" || len(dels) != 1 {
		t.Fatalf("expected 1 delivery, got (%+v, %q)", dels, reason)
	}
	if dels[0].DeliverTick < now {
		t.Fatalf("delivery tick wrapped below now: got %d < %d", dels[0].DeliverTick, now)
	}

	disk := NewFakeDisk(DiskConfig{
		MinFsyncTicks: 0,
		MaxFsyncTicks: uint64(math.MaxInt64) + 100,
	}, rand.New(rand.NewSource(88)))
	done := disk.Write(now, node.Persist{BatchID: 1, HS: raft.HardState{Term: 1}})
	if done < now {
		t.Fatalf("fsync done tick wrapped below now: got %d < %d", done, now)
	}
}
