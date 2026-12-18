package sim

import (
	"bytes"
	"encoding/hex"
	"fmt"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// TraceEvent captures a single simulation event or executed driver action in
// deterministic order.
type TraceEvent struct {
	Tick    uint64
	Seq     uint64
	Kind    string
	Node    raft.NodeID
	BatchID node.BatchID
	From    raft.NodeID
	To      raft.NodeID
	MsgType raft.MessageType
	Term    uint64
	Index   uint64
	ReqID   uint64
	Detail  string
}

// Observer receives trace events as they occur at dispatch and action
// execution points.
type Observer interface {
	OnTraceEvent(ev TraceEvent)
}

// Trace stores the ordered log of all events and executed actions in a run.
type Trace struct {
	Events []TraceEvent
}

// Record appends ev to the trace.
func (t *Trace) Record(ev TraceEvent) {
	t.Events = append(t.Events, ev)
}

// Bytes serializes the trace into a canonical, deterministic byte stream.
func (t *Trace) Bytes() []byte {
	var buf bytes.Buffer
	for _, ev := range t.Events {
		fmt.Fprintf(&buf, "t=%d seq=%d kind=%s node=%d", ev.Tick, ev.Seq, ev.Kind, ev.Node)
		if ev.BatchID != 0 {
			fmt.Fprintf(&buf, " batch=%d", ev.BatchID)
		}
		if ev.From != 0 {
			fmt.Fprintf(&buf, " from=%d", ev.From)
		}
		if ev.To != 0 {
			fmt.Fprintf(&buf, " to=%d", ev.To)
		}
		if ev.MsgType != 0 {
			fmt.Fprintf(&buf, " msg=%s", ev.MsgType)
		}
		if ev.Term != 0 {
			fmt.Fprintf(&buf, " term=%d", ev.Term)
		}
		if ev.Index != 0 {
			fmt.Fprintf(&buf, " idx=%d", ev.Index)
		}
		if ev.ReqID != 0 {
			fmt.Fprintf(&buf, " req=%d", ev.ReqID)
		}
		if ev.Detail != "" {
			fmt.Fprintf(&buf, " detail=%s", ev.Detail)
		}
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

// String returns the canonical text representation of the trace.
func (t *Trace) String() string {
	return string(t.Bytes())
}

func formatCmd(cmd []byte) string {
	return hex.EncodeToString(cmd)
}
