package kv

import (
	"maps"

	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// Eventual consistency with last-writer-wins on wall-clock timestamps, in
// the style of Cassandra's per-cell timestamps. Any replica accepts a write,
// stamps it with its own local clock and acknowledges immediately. Replicas
// exchange state in the background every AntiEntropy period, so a write is
// invisible elsewhere for a while (replication lag). On conflict the higher
// timestamp wins.
//
// It is always available and replicas always converge, but "last" means
// "largest timestamp", not "happened last". With clock skew, a write that
// really happened later (even one that read the earlier value first) can
// carry a smaller timestamp and be silently discarded: a lost update.
type lwwValue struct {
	TS     sim.Time
	Origin int
	Value  int
}

func (a lwwValue) less(b lwwValue) bool {
	return a.TS < b.TS || (a.TS == b.TS && a.Origin < b.Origin)
}

type (
	eRead struct {
		Op  uint64
		Key string
	}
	ePut struct {
		Op    uint64
		Key   string
		Value int
	}
	eResp struct {
		Op    uint64
		Value int
	}
	eState struct{ Data map[string]lwwValue }
)

type lwwReplica struct {
	w     *sim.World
	id    sim.NodeID
	peers []sim.NodeID
	last  sim.Time
	data  map[string]lwwValue
}

func (r *lwwReplica) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case eRead:
		r.w.Send(r.id, from, eResp{m.Op, r.data[m.Key].Value})
	case ePut:
		ts := max(r.w.LocalClock(r.id), r.last+1) // local clock, kept monotonic per replica
		r.last = ts
		v := map[string]lwwValue{m.Key: {ts, int(r.id), m.Value}}
		r.merge(v)
		r.w.Send(r.id, from, eResp{m.Op, 0})
	case eState:
		r.merge(m.Data)
	}
}

func (r *lwwReplica) merge(in map[string]lwwValue) {
	for k, v := range in {
		if cur, ok := r.data[k]; !ok || cur.less(v) {
			r.data[k] = v
		}
	}
}

func (r *lwwReplica) gossip(state map[string]lwwValue) {
	for _, p := range r.peers {
		if p != r.id {
			r.w.Send(r.id, p, eState{maps.Clone(state)})
		}
	}
}

type lwwStore struct {
	w    *sim.World
	opt  Options
	reps []*lwwReplica
}

func newEventual(w *sim.World, opt Options) *lwwStore {
	s := &lwwStore{w: w, opt: opt}
	for _, id := range ids(opt.Replicas) {
		r := &lwwReplica{w: w, id: id, peers: ids(opt.Replicas), data: map[string]lwwValue{}}
		s.reps = append(s.reps, r)
		w.Add(id, r)
	}
	w.Every(opt.AntiEntropy, func() { // full-state anti-entropy
		for _, r := range s.reps {
			r.gossip(r.data)
		}
	})
	return s
}

func (s *lwwStore) Replicas() []sim.NodeID { return ids(len(s.reps)) }

func (s *lwwStore) NewClient(id sim.NodeID, route Router) Client {
	return &lwwClient{client: client{w: s.w, id: id, timeout: s.opt.Timeout}, route: route}
}

func (s *lwwStore) Final() map[string]int {
	out := map[string]int{}
	for k, v := range s.reps[0].data {
		out[k] = v.Value
	}
	return out
}

func (s *lwwStore) Converged() (bool, bool) {
	var states []map[string]lwwValue
	for _, r := range s.reps {
		states = append(states, r.data)
	}
	return allEqual(states), true
}

// lwwClient has no session: each request may go to a different replica.
type lwwClient struct {
	client
	route Router
}

func (c *lwwClient) Do(req Request, done func(Response)) {
	op := c.begin(done)
	var msg any = eRead{op, req.Key}
	if req.Kind == history.Write {
		msg = ePut{op, req.Key, req.Value}
	}
	c.w.Send(c.id, c.route(), msg)
}

func (c *lwwClient) Receive(from sim.NodeID, msg any) {
	if m, ok := msg.(eResp); ok && c.active(m.Op) {
		c.finish(Response{OK: true, Value: m.Value, Node: int(from)})
	}
}
