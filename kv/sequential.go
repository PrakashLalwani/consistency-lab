package kv

import (
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// Sequential consistency via a sequencer (Attiya & Welch's "local read"
// algorithm): every write is forwarded to one sequencer, which assigns it the
// next slot in a single log and broadcasts it. Every replica applies the log
// in slot order. Reads are answered from the client's home replica without
// any coordination; a write is acknowledged only once the client's home
// replica has applied it, so a client always reads its own writes.
//
// The result is one total order of writes that all replicas agree on and
// that respects each client's program order: sequential consistency. It is
// not linearizable: a client whose home replica lags can read a stale value
// after another client's write has already returned.
//
// The sequencer is a single point of failure for writes. A production system
// would replicate the log with a consensus protocol; that is out of scope.
type sEntry struct {
	Client sim.NodeID
	Home   sim.NodeID
	Op     uint64
	Key    string
	Value  int
}

type (
	sRead struct {
		Op  uint64
		Key string
	}
	sReadResp struct {
		Op    uint64
		Value int
	}
	sWrite struct {
		Op    uint64
		Key   string
		Value int
	}
	sWriteResp struct{ Op uint64 }
	sForward   struct{ E sEntry }
	sApply     struct {
		Slot int
		E    sEntry
	}
	sSync struct{ Next int }
)

const sequencer sim.NodeID = 0

type seqReplica struct {
	w       *sim.World
	id      sim.NodeID
	peers   []sim.NodeID
	log     []sEntry // only used on the sequencer
	applied int      // slots [0, applied) are applied
	pending map[int]sEntry
	data    map[string]int
}

func (r *seqReplica) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case sRead:
		r.w.Send(r.id, from, sReadResp{m.Op, r.data[m.Key]})
	case sWrite:
		r.w.Send(r.id, sequencer, sForward{sEntry{from, r.id, m.Op, m.Key, m.Value}})
	case sForward: // on the sequencer
		r.log = append(r.log, m.E)
		for _, p := range r.peers {
			r.w.Send(r.id, p, sApply{len(r.log) - 1, m.E})
		}
	case sSync: // on the sequencer: resend what the replica is missing
		for s := m.Next; s < len(r.log) && s < m.Next+32; s++ {
			r.w.Send(r.id, from, sApply{s, r.log[s]})
		}
	case sApply:
		if m.Slot >= r.applied {
			r.pending[m.Slot] = m.E
		}
		for e, ok := r.pending[r.applied]; ok; e, ok = r.pending[r.applied] {
			delete(r.pending, r.applied)
			r.applied++
			r.data[e.Key] = e.Value
			if e.Home == r.id {
				r.w.Send(r.id, e.Client, sWriteResp{e.Op})
			}
		}
	}
}

type seqStore struct {
	w    *sim.World
	opt  Options
	reps []*seqReplica
}

func newSequential(w *sim.World, opt Options) *seqStore {
	s := &seqStore{w: w, opt: opt}
	for _, id := range ids(opt.Replicas) {
		r := &seqReplica{w: w, id: id, peers: ids(opt.Replicas),
			pending: map[int]sEntry{}, data: map[string]int{}}
		s.reps = append(s.reps, r)
		w.Add(id, r)
	}
	// Anti-entropy: replicas pull missing log slots, which recovers from
	// dropped messages and from partitions once they heal.
	w.Every(opt.AntiEntropy, func() {
		for _, r := range s.reps {
			w.Send(r.id, sequencer, sSync{r.applied})
		}
	})
	return s
}

func (s *seqStore) Replicas() []sim.NodeID { return ids(len(s.reps)) }

func (s *seqStore) NewClient(id sim.NodeID, route Router) Client {
	return &seqClient{client: client{w: s.w, id: id, timeout: s.opt.Timeout}, home: route()}
}

func (s *seqStore) Final() map[string]int { return s.reps[sequencer].data }

func (s *seqStore) Converged() (bool, bool) {
	var states []map[string]int
	for _, r := range s.reps {
		states = append(states, r.data)
	}
	return allEqual(states), true
}

// seqClient sticks to one home replica: switching replicas would let a
// client observe two different prefixes of the log out of order.
type seqClient struct {
	client
	home sim.NodeID
}

func (c *seqClient) Do(req Request, done func(Response)) {
	op := c.begin(done)
	if req.Kind == history.Read {
		c.w.Send(c.id, c.home, sRead{op, req.Key})
	} else {
		c.w.Send(c.id, c.home, sWrite{op, req.Key, req.Value})
	}
}

func (c *seqClient) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case sReadResp:
		if c.active(m.Op) {
			c.finish(Response{OK: true, Value: m.Value, Node: int(from)})
		}
	case sWriteResp:
		if c.active(m.Op) {
			c.finish(Response{OK: true, Node: int(from)})
		}
	}
}
