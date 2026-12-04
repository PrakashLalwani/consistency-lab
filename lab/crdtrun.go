package lab

import (
	"fmt"

	"github.com/PrakashLalwani/consistency-lab/check"
	"github.com/PrakashLalwani/consistency-lab/crdt"
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/kv"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// The CRDT experiment: every replica holds a PN-Counter ("hits"), an OR-Set
// ("cart"), and, for contrast, a counter kept the naive way: a last-writer-
// wins register updated by read-modify-write with the replica's wall clock.
// Any replica accepts any update and acknowledges at once; replicas gossip
// full state periodically.

type crdtState struct {
	Hits  crdt.PNCounter
	Cart  crdt.ORSet[int]
	Naive crdt.LWWRegister[int]
}

func (s crdtState) merge(o crdtState) crdtState {
	return crdtState{s.Hits.Merge(o.Hits), s.Cart.Merge(o.Cart), s.Naive.Merge(o.Naive)}
}

func (s crdtState) equal(o crdtState) bool {
	return s.Hits.Equal(o.Hits) && s.Cart.Equal(o.Cart) && s.Naive.Equal(o.Naive)
}

type (
	crdtOp struct {
		Op  uint64
		Req kv.Request
	}
	crdtAck    struct{ Op uint64 }
	crdtGossip struct{ S crdtState }
)

type crdtReplica struct {
	w     *sim.World
	id    sim.NodeID
	name  string
	last  sim.Time
	state crdtState
}

func (r *crdtReplica) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case crdtOp:
		s := &r.state
		switch m.Req.Kind {
		case history.Inc:
			s.Hits.Add(r.name, m.Req.Value)
			r.last = max(r.w.LocalClock(r.id), r.last+1)
			s.Naive = s.Naive.Set(s.Naive.Value+m.Req.Value, r.last, r.name)
		case history.Add:
			s.Cart.Add(r.name, m.Req.Value)
		case history.Remove:
			s.Cart.Remove(m.Req.Value)
		}
		r.w.Send(r.id, from, crdtAck{m.Op})
	case crdtGossip:
		r.state = r.state.merge(m.S)
	}
}

type crdtStore struct {
	w    *sim.World
	opt  kv.Options
	reps []*crdtReplica
}

func newCRDTStore(w *sim.World, opt kv.Options) *crdtStore {
	s := &crdtStore{w: w, opt: opt}
	for i := 0; i < opt.Replicas; i++ {
		r := &crdtReplica{w: w, id: sim.NodeID(i), name: fmt.Sprintf("r%d", i),
			state: crdtState{crdt.NewPNCounter(), crdt.NewORSet[int](), crdt.LWWRegister[int]{}}}
		s.reps = append(s.reps, r)
		w.Add(r.id, r)
	}
	empty := crdtState{crdt.NewPNCounter(), crdt.NewORSet[int](), crdt.LWWRegister[int]{}}
	w.Every(opt.AntiEntropy, func() {
		for _, r := range s.reps {
			for _, p := range s.reps {
				if p != r {
					w.Send(r.id, p.id, crdtGossip{r.state.merge(empty)}) // merge with empty = deep copy
				}
			}
		}
	})
	return s
}

func (s *crdtStore) ids() []sim.NodeID {
	var out []sim.NodeID
	for _, r := range s.reps {
		out = append(out, r.id)
	}
	return out
}

func (s *crdtStore) newClient(id sim.NodeID, route kv.Router) kv.Client {
	return &crdtClient{w: s.w, id: id, route: route}
}

type crdtClient struct {
	w     *sim.World
	id    sim.NodeID
	route kv.Router
	seq   uint64
	done  func(kv.Response)
}

func (c *crdtClient) Do(req kv.Request, done func(kv.Response)) {
	c.seq++
	op := c.seq
	c.done = done
	c.w.After(Timeout, func() { c.finish(op, kv.Response{Node: -1}) })
	c.w.Send(c.id, c.route(), crdtOp{op, req})
}

func (c *crdtClient) Receive(from sim.NodeID, msg any) {
	if m, ok := msg.(crdtAck); ok {
		c.finish(m.Op, kv.Response{OK: true, Node: int(from)})
	}
}

func (c *crdtClient) finish(op uint64, r kv.Response) {
	if op == c.seq && c.done != nil {
		d := c.done
		c.done = nil
		d(r)
	}
}

func (s *crdtStore) verdicts(rep *Report) {
	final := s.reps[0].state
	conv := check.Result{Property: check.Convergence, Verdict: check.Pass}
	for _, r := range s.reps[1:] {
		if !r.state.equal(final) {
			conv.Verdict, conv.Detail = check.Fail, "replicas still differ after heal"
		}
	}
	// Acknowledged deltas must all be counted. A timed-out delta may or may
	// not have been applied, so it widens the acceptable range.
	acked, lo, hi := 0, 0, 0
	for _, o := range rep.History.Ops {
		if o.Kind != history.Inc {
			continue
		}
		if o.Status == history.OK {
			acked += o.Value
		} else if o.Value < 0 {
			lo += o.Value
		} else {
			hi += o.Value
		}
	}
	counter := func(name string, got int) check.Result {
		res := check.Result{Property: check.NoLostUpdates + " (" + name + ")", Verdict: check.Pass}
		if got < acked+lo || got > acked+hi {
			res.Verdict = check.Fail
			res.Detail = fmt.Sprintf("final value %d, but acknowledged increments and decrements sum to %d", got, acked)
		}
		return res
	}
	adds := check.Result{Property: "acknowledged adds survive (OR-Set)", Verdict: check.Pass}
	for _, o := range rep.History.Ops {
		if o.Kind == history.Add && o.Status == history.OK && o.Value > 4 && !final.Cart.Contains(o.Value) {
			adds.Verdict, adds.Counterexample = check.Fail, []history.Op{o}
			adds.Detail = fmt.Sprintf("element %d was added, never removed, and is missing", o.Value)
			break
		}
	}
	rep.Final = map[string]int{"hits": final.Hits.Value(), "naive-counter": final.Naive.Value}
	rep.Results = []check.Result{conv, counter("PN-Counter", final.Hits.Value()),
		counter("LWW read-modify-write counter", final.Naive.Value), adds}
}
