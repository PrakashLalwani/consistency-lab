package kv

import (
	"slices"

	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// VC is a vector clock: entry i counts the writes originated at replica i
// that are included.
type VC []int

func (a VC) leq(b VC) bool {
	for i, x := range a {
		if x > b[i] {
			return false
		}
	}
	return true
}

func (a VC) merge(b VC) VC {
	out := slices.Clone(a)
	for i, x := range b {
		out[i] = max(out[i], x)
	}
	return out
}

func (a VC) sum() (s int) {
	for _, x := range a {
		s += x
	}
	return
}

// cWrite is a write plus its causal dependencies.
type cWrite struct {
	Origin int
	VC     VC // VC[Origin] is this write's sequence number at its origin
	Key    string
	Value  int
}

// wins orders concurrent writes deterministically so replicas converge.
// If a happens-before b then sum(a.VC) < sum(b.VC), so this total order
// extends causality: a causally later write always wins. This makes the
// store "causal+" (causal consistency with convergent conflict handling).
func (a cWrite) wins(b cWrite) bool {
	sa, sb := a.VC.sum(), b.VC.sum()
	return sa > sb || (sa == sb && a.Origin > b.Origin)
}

type (
	cRead struct {
		Op    uint64
		Key   string
		Token VC
	}
	cPut struct {
		Op    uint64
		Key   string
		Value int
		Token VC
	}
	cResp struct {
		Op    uint64
		Value int
		Dep   VC // causal past of what the client just observed or wrote
	}
	cRepl struct{ W cWrite }
	cSync struct{ Have VC }
)

// causalReplica applies a remote write only after everything it depends on
// (causal delivery), and serves a client only once it has caught up with the
// client's session token. The token is the client's own causal past, so the
// client can move between replicas and still read its writes and never go
// back in time.
type causalReplica struct {
	w       *sim.World
	id      sim.NodeID
	peers   []sim.NodeID
	vc      VC
	data    map[string]cWrite
	log     []cWrite // every applied write, in an order consistent with causality
	pending []cWrite // received but not yet deliverable
	waiting []parked // client requests waiting for this replica to catch up
}

type parked struct {
	from sim.NodeID
	msg  any
}

func (r *causalReplica) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case cRead:
		r.serveOrPark(from, msg, m.Token)
	case cPut:
		r.serveOrPark(from, msg, m.Token)
	case cRepl:
		r.receive(m.W)
	case cSync:
		for _, w := range r.log {
			if w.VC[w.Origin] > m.Have[w.Origin] {
				r.w.Send(r.id, from, cRepl{w})
			}
		}
	}
}

func (r *causalReplica) serveOrPark(from sim.NodeID, msg any, token VC) {
	if !token.leq(r.vc) {
		r.waiting = append(r.waiting, parked{from, msg})
		return
	}
	switch m := msg.(type) {
	case cRead:
		cur := r.data[m.Key]
		r.w.Send(r.id, from, cResp{m.Op, cur.Value, slices.Clone(cur.VC)})
	case cPut:
		r.vc[r.id]++
		w := cWrite{Origin: int(r.id), VC: slices.Clone(r.vc), Key: m.Key, Value: m.Value}
		r.apply(w) // replicated lazily by the periodic sync, like the eventual mode
		r.w.Send(r.id, from, cResp{m.Op, 0, w.VC})
	}
}

func (r *causalReplica) receive(w cWrite) {
	if w.VC[w.Origin] <= r.vc[w.Origin] {
		return // already applied
	}
	for _, p := range r.pending {
		if p.Origin == w.Origin && p.VC[p.Origin] == w.VC[w.Origin] {
			return // already buffered
		}
	}
	r.pending = append(r.pending, w)
	for progress := true; progress; {
		progress = false
		for i, p := range r.pending {
			if r.deliverable(p) {
				r.pending = slices.Delete(r.pending, i, i+1)
				r.apply(p)
				progress = true
				break
			}
		}
	}
	parkedReqs := r.waiting
	r.waiting = nil
	for _, p := range parkedReqs {
		r.Receive(p.from, p.msg)
	}
}

// deliverable: the next write from its origin, and everything it saw from
// other replicas is already applied here.
func (r *causalReplica) deliverable(w cWrite) bool {
	for i, x := range w.VC {
		if i == w.Origin && x != r.vc[i]+1 || i != w.Origin && x > r.vc[i] {
			return false
		}
	}
	return true
}

func (r *causalReplica) apply(w cWrite) {
	r.vc[w.Origin] = w.VC[w.Origin]
	if cur, ok := r.data[w.Key]; !ok || w.wins(cur) {
		r.data[w.Key] = w
	}
	r.log = append(r.log, w)
}

type causalStore struct {
	w    *sim.World
	opt  Options
	reps []*causalReplica
}

func newCausal(w *sim.World, opt Options) *causalStore {
	s := &causalStore{w: w, opt: opt}
	for _, id := range ids(opt.Replicas) {
		r := &causalReplica{w: w, id: id, peers: ids(opt.Replicas),
			vc: make(VC, opt.Replicas), data: map[string]cWrite{}}
		s.reps = append(s.reps, r)
		w.Add(id, r)
	}
	w.Every(opt.AntiEntropy, func() {
		for _, r := range s.reps {
			for _, p := range r.peers {
				if p != r.id {
					w.Send(r.id, p, cSync{slices.Clone(r.vc)})
				}
			}
		}
	})
	return s
}

func (s *causalStore) Replicas() []sim.NodeID { return ids(len(s.reps)) }

func (s *causalStore) NewClient(id sim.NodeID, route Router) Client {
	return &causalClient{client: client{w: s.w, id: id, timeout: s.opt.Timeout},
		route: route, token: make(VC, len(s.reps))}
}

func (s *causalStore) Final() map[string]int { return values(s.reps[0].data) }

func (s *causalStore) Converged() (bool, bool) {
	var states []map[string]int
	for _, r := range s.reps {
		states = append(states, values(r.data))
	}
	return allEqual(states), true
}

func values(m map[string]cWrite) map[string]int {
	out := map[string]int{}
	for k, w := range m {
		out[k] = w.Value
	}
	return out
}

// causalClient carries a session token (its causal past) between replicas.
type causalClient struct {
	client
	route Router
	token VC
}

func (c *causalClient) Do(req Request, done func(Response)) {
	op := c.begin(done)
	var msg any = cRead{op, req.Key, slices.Clone(c.token)}
	if req.Kind == history.Write {
		msg = cPut{op, req.Key, req.Value, slices.Clone(c.token)}
	}
	c.w.Send(c.id, c.route(), msg)
}

func (c *causalClient) Receive(from sim.NodeID, msg any) {
	if m, ok := msg.(cResp); ok && c.active(m.Op) {
		if m.Dep != nil {
			c.token = c.token.merge(m.Dep)
		}
		c.finish(Response{OK: true, Value: m.Value, Node: int(from)})
	}
}
