package sim

import (
	"fmt"
	"math/rand"

	"github.com/golang-one-love/go-raft-kv/internal/node"
	"github.com/golang-one-love/go-raft-kv/internal/raft"
)

// EchoDriver is a pure, deterministic stub implementation of node.Driver used
// to exercise the simulator skeleton without any Raft protocol logic.
//
// It follows ORD-1 by gating outgoing Send actions behind OnFsyncDone(BatchID).
type EchoDriver struct {
	id           raft.NodeID
	peers        []raft.NodeID
	rng          *rand.Rand
	tickCount    uint64
	nextSendTick uint64
	term         uint64
	nextIndex    uint64
	nextBatchID  node.BatchID
	gatedSends   map[node.BatchID][]node.Send
	gatedApplies map[node.BatchID][]node.Apply
	pendingReqs  map[uint64]uint64
}

var _ node.Driver = (*EchoDriver)(nil)

// EchoDriverFactory creates an EchoDriver suitable for SimConfig.Factory.
func EchoDriverFactory(id raft.NodeID, peers []raft.NodeID, rng *rand.Rand, hs raft.HardState, log []raft.Entry) node.Driver {
	return NewEchoDriver(id, peers, rng, hs, log)
}

// NewEchoDriver initializes a deterministic echo stub from recovered durable state.
func NewEchoDriver(id raft.NodeID, peers []raft.NodeID, rng *rand.Rand, hs raft.HardState, log []raft.Entry) *EchoDriver {
	sortedPeers := sortedUniqueNodeIDs(peers)
	filtered := make([]raft.NodeID, 0, len(sortedPeers))
	for _, p := range sortedPeers {
		if p != id {
			filtered = append(filtered, p)
		}
	}

	var lastIndex uint64
	for _, e := range log {
		if e.Index > lastIndex {
			lastIndex = e.Index
		}
	}

	term := hs.Term
	if term == 0 {
		term = 1
	}

	return &EchoDriver{
		id:           id,
		peers:        filtered,
		rng:          rng,
		nextSendTick: 1 + uint64(rng.Intn(4)),
		term:         term,
		nextIndex:    lastIndex,
		nextBatchID:  1,
		gatedSends:   make(map[node.BatchID][]node.Send),
		gatedApplies: make(map[node.BatchID][]node.Apply),
		pendingReqs:  make(map[uint64]uint64),
	}
}

// OnTick advances the stub clock and periodically emits a Persist + gated
// heartbeat ping to a deterministically chosen peer.
func (d *EchoDriver) OnTick() []node.Action {
	d.tickCount++
	if len(d.peers) == 0 || d.tickCount < d.nextSendTick {
		return nil
	}
	d.nextSendTick = d.tickCount + 2 + uint64(d.rng.Intn(4))

	peer := d.peers[d.rng.Intn(len(d.peers))]
	batchID := d.allocBatchID()
	d.nextIndex++

	entry := raft.Entry{
		Term:  d.term,
		Index: d.nextIndex,
		Cmd:   []byte(fmt.Sprintf("ping:%d:%d", d.id, d.tickCount)),
	}
	d.gatedSends[batchID] = append(d.gatedSends[batchID], node.Send{
		BatchID: batchID,
		To:      peer,
		Msg: raft.Message{
			Type:         raft.MsgHeartbeat,
			From:         d.id,
			To:           peer,
			Term:         d.term,
			PrevLogIndex: d.nextIndex,
		},
	})

	return []node.Action{
		node.Persist{
			BatchID: batchID,
			HS:      raft.HardState{Term: d.term},
			Entries: []raft.Entry{entry},
		},
	}
}

// OnMessage echoes incoming request messages back to the sender after local
// persistence completes; response messages are absorbed without replying.
func (d *EchoDriver) OnMessage(m raft.Message) []node.Action {
	var respType raft.MessageType
	switch m.Type {
	case raft.MsgHeartbeat:
		respType = raft.MsgHeartbeatResp
	case raft.MsgApp:
		respType = raft.MsgAppResp
	case raft.MsgVote:
		respType = raft.MsgVoteResp
	default:
		return nil
	}

	batchID := d.allocBatchID()
	d.gatedSends[batchID] = append(d.gatedSends[batchID], node.Send{
		BatchID: batchID,
		To:      m.From,
		Msg: raft.Message{
			Type:       respType,
			From:       d.id,
			To:         m.From,
			Term:       d.term,
			Success:    true,
			MatchIndex: m.PrevLogIndex,
		},
	})

	return []node.Action{
		node.Persist{
			BatchID: batchID,
			HS:      raft.HardState{Term: d.term},
		},
	}
}

// OnClientReq persists a synthetic entry and gates peer broadcasts and Apply
// behind OnFsyncDone.
func (d *EchoDriver) OnClientReq(req node.ClientReq) []node.Action {
	batchID := d.allocBatchID()
	d.nextIndex++
	cmdCopy := cloneBytes(req.Cmd)

	entry := raft.Entry{
		Term:  d.term,
		Index: d.nextIndex,
		Cmd:   cmdCopy,
	}
	d.pendingReqs[d.nextIndex] = req.ReqID

	for _, peer := range d.peers {
		d.gatedSends[batchID] = append(d.gatedSends[batchID], node.Send{
			BatchID: batchID,
			To:      peer,
			Msg: raft.Message{
				Type:         raft.MsgApp,
				From:         d.id,
				To:           peer,
				Term:         d.term,
				PrevLogIndex: d.nextIndex,
				Entries:      []raft.Entry{entry},
			},
		})
	}
	d.gatedApplies[batchID] = append(d.gatedApplies[batchID], node.Apply{
		Index: d.nextIndex,
		Cmd:   cmdCopy,
	})

	return []node.Action{
		node.Persist{
			BatchID: batchID,
			HS:      raft.HardState{Term: d.term},
			Entries: []raft.Entry{entry},
		},
	}
}

// OnFsyncDone releases all Send and Apply actions gated on id.
func (d *EchoDriver) OnFsyncDone(id node.BatchID) []node.Action {
	sends := d.gatedSends[id]
	delete(d.gatedSends, id)

	applies := d.gatedApplies[id]
	delete(d.gatedApplies, id)

	if len(sends) == 0 && len(applies) == 0 {
		return nil
	}

	actions := make([]node.Action, 0, len(sends)+len(applies))
	for _, s := range sends {
		actions = append(actions, s)
	}
	for _, a := range applies {
		actions = append(actions, a)
	}
	return actions
}

// OnApplyDone emits a Reply for the matching pending client request and clears
// the entry to keep memory bounded (ADR-15).
func (d *EchoDriver) OnApplyDone(res node.ApplyResult) []node.Action {
	reqID, ok := d.pendingReqs[res.Index]
	if !ok {
		return nil
	}
	delete(d.pendingReqs, res.Index)

	return []node.Action{
		node.Reply{
			ReqID: reqID,
			Result: node.Result{
				Index: res.Index,
				Value: cloneBytes(res.Value),
				Found: res.Found,
				Err:   res.Err,
			},
		},
	}
}

func (d *EchoDriver) allocBatchID() node.BatchID {
	id := d.nextBatchID
	d.nextBatchID++
	return id
}
