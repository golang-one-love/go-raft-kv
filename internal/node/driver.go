// Package node defines the pure, I/O-free Driver contract and declarative
// Action types mediating between internal/raft and the runtime or simulator
// (docs/design.md §5).
package node

import "github.com/golang-one-love/go-raft-kv/internal/raft"

// BatchID uniquely identifies an asynchronous WAL persistence batch used to
// gate outgoing Send actions until fsync completes (ORD-1).
type BatchID uint64

// ClientReq represents a client operation submitted to the node driver.
type ClientReq struct {
	ReqID uint64
	Cmd   []byte
}

// ApplyResult carries the outcome of applying a committed entry to the KV
// state machine.
type ApplyResult struct {
	Index uint64
	Value []byte
	Found bool
	Err   error
}

// Result is the outcome delivered back to a client via a Reply action.
type Result struct {
	Index      uint64
	Value      []byte
	Found      bool
	LeaderHint raft.NodeID // non-zero when redirecting to a known leader
	Err        error
}

// Action is a declarative side effect emitted by a Driver and executed by the
// runtime or simulator.
type Action interface {
	isAction()
}

// Persist is handed to the WAL writer; completion arrives via OnFsyncDone.
type Persist struct {
	BatchID BatchID
	HS      raft.HardState
	Entries []raft.Entry
}

func (Persist) isAction() {}

// Send is released to peer queues only AFTER OnFsyncDone(BatchID).
type Send struct {
	BatchID BatchID
	To      raft.NodeID
	Msg     raft.Message
}

func (Send) isAction() {}

// Apply feeds the state machine strictly in increasing index order.
type Apply struct {
	Index uint64
	Cmd   []byte
}

func (Apply) isAction() {}

// Reply answers a client after Apply of the corresponding index (or immediately
// on redirect/cancellation).
type Reply struct {
	ReqID  uint64
	Result Result
}

func (Reply) isAction() {}

// Driver is the deterministic, I/O-free ordering layer between Raft Core and
// the runtime or simulator. Both cmd/node and internal/sim drive nodes through
// this single interface.
type Driver interface {
	OnTick() []Action
	OnMessage(m raft.Message) []Action
	OnClientReq(req ClientReq) []Action
	OnFsyncDone(id BatchID) []Action
	OnApplyDone(res ApplyResult) []Action
}
