// Package raft defines the pure domain contract types and Core state machine
// interface for the Raft consensus protocol (docs/design.md §4).
//
// Contract: no I/O, no wall clock, no goroutines, and no forbidden imports.
package raft

import "math/rand"

// NodeID uniquely identifies a node in the Raft cluster. Zero means "none".
type NodeID uint64

// Role represents a server's current Raft role.
type Role uint8

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

// String returns the canonical role name.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// MessageType identifies the kind of inter-node Raft protocol message.
type MessageType uint8

const (
	MsgVote MessageType = iota + 1
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
)

// String returns the canonical message type name.
func (t MessageType) String() string {
	switch t {
	case MsgVote:
		return "MsgVote"
	case MsgVoteResp:
		return "MsgVoteResp"
	case MsgApp:
		return "MsgApp"
	case MsgAppResp:
		return "MsgAppResp"
	case MsgHeartbeat:
		return "MsgHeartbeat"
	case MsgHeartbeatResp:
		return "MsgHeartbeatResp"
	default:
		return "MsgUnknown"
	}
}

// Message is a pure domain representation of an inter-node Raft RPC.
// Wire encoding (protobuf) is isolated in internal/transport (ADR-3).
type Message struct {
	Type          MessageType
	From          NodeID
	To            NodeID
	Term          uint64
	LastLogIndex  uint64
	LastLogTerm   uint64
	VoteGranted   bool
	PrevLogIndex  uint64
	PrevLogTerm   uint64
	Entries       []Entry
	LeaderCommit  uint64
	Success       bool
	MatchIndex    uint64
	ConflictIndex uint64
	ConflictTerm  uint64
}

// Entry is a single replicated Raft log entry.
type Entry struct {
	Term  uint64
	Index uint64 // 1-based; index 0 is a dummy boundary
	Cmd   []byte
}

// HardState is the durable Raft metadata required by Figure 2.
type HardState struct {
	Term   uint64
	Vote   NodeID // votedFor; 0 = none
	Commit uint64 // optional optimization, not required by protocol
}

// SoftState carries volatile role, term, and leader information for observers
// and the driver.
type SoftState struct {
	Role   Role
	Term   uint64
	Leader NodeID // 0 = unknown
}

// Ready encapsulates pending outputs produced by Core for the driver to execute.
type Ready struct {
	HardState        HardState // persist BEFORE sending anything
	Entries          []Entry   // persist BEFORE sending anything
	Messages         []Message // send AFTER persist
	CommittedEntries []Entry   // apply AFTER send
	SoftState        SoftState // role/term/leader changes, informational
}

// Config holds static configuration parameters for a Raft Core instance.
// All timeouts are expressed in logical ticks (C-2).
type Config struct {
	ID                    NodeID
	Peers                 []NodeID
	ElectionTimeoutTicks  int
	HeartbeatTimeoutTicks int
	Rand                  *rand.Rand // injected PRNG; global math/rand is forbidden (C-3)
	MaxInflight           int
}

// Core is a deterministic protocol state machine.
// Contract: driven by a single loop; not thread-safe; no I/O, no wall clock,
// no goroutines. Randomness is injected via Config.Rand.
type Core interface {
	Tick()                    // advance logical clock by one tick
	Step(m Message) error     // feed an incoming message
	Propose(cmd []byte) error // client entry point; leader only
	Ready() Ready             // pending outputs, if any
	Advance()                 // acknowledge that outputs were processed
}
