package kv

import (
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// Version orders writes: a logical timestamp, tie-broken by writer id and
// then by the writer's own operation counter. ABD needs every write to carry
// a unique tag. (TS, Writer) alone is not enough once writers can crash: a
// writer whose write reached one replica, then restarted and read a quorum
// that missed it, would mint the same (TS, Writer) for a different value.
// The lab's crash fault found exactly that.
type Version struct {
	TS     int
	Writer int
	Seq    uint64
	Value  int
}

func (a Version) Less(b Version) bool {
	if a.TS != b.TS {
		return a.TS < b.TS
	}
	if a.Writer != b.Writer {
		return a.Writer < b.Writer
	}
	return a.Seq < b.Seq
}

type (
	qGet struct {
		Op  uint64
		Key string
	}
	qGetResp struct {
		Op  uint64
		Ver Version
	}
	qPut struct {
		Op  uint64
		Key string
		Ver Version
	}
	qPutResp struct{ Op uint64 }
)

// quorumReplica is deliberately dumb: it stores the highest version it has
// seen per key. All the protocol logic lives in the client (coordinator).
type quorumReplica struct {
	w    *sim.World
	id   sim.NodeID
	data map[string]Version
}

func (r *quorumReplica) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case qGet:
		r.w.Send(r.id, from, qGetResp{m.Op, r.data[m.Key]})
	case qPut:
		if r.data[m.Key].Less(m.Ver) {
			r.data[m.Key] = m.Ver
		}
		r.w.Send(r.id, from, qPutResp{m.Op})
	}
}

type quorumStore struct {
	w         *sim.World
	opt       Options
	reps      []*quorumReplica
	writeBack bool
}

func newQuorum(w *sim.World, opt Options, writeBack bool) *quorumStore {
	s := &quorumStore{w: w, opt: opt, writeBack: writeBack}
	for _, id := range ids(opt.Replicas) {
		r := &quorumReplica{w: w, id: id, data: map[string]Version{}}
		s.reps = append(s.reps, r)
		w.Add(id, r)
	}
	return s
}

func (s *quorumStore) Replicas() []sim.NodeID { return ids(len(s.reps)) }

// quorum is a majority, so any read quorum intersects any write quorum
// (R + W > N with R = W = floor(N/2)+1).
func (s *quorumStore) quorum() int { return len(s.reps)/2 + 1 }

func (s *quorumStore) NewClient(id sim.NodeID, _ Router) Client {
	return &quorumClient{client: client{w: s.w, id: id, timeout: s.opt.Timeout}, s: s}
}

// Final is what a read of every replica would return: the highest version.
func (s *quorumStore) Final() map[string]int {
	best := map[string]Version{}
	for _, r := range s.reps {
		for k, v := range r.data {
			if best[k].Less(v) {
				best[k] = v
			}
		}
	}
	out := map[string]int{}
	for k, v := range best {
		out[k] = v.Value
	}
	return out
}

func (s *quorumStore) Converged() (bool, bool) { return false, false }

// quorumClient coordinates one operation in two phases.
//
// Write: phase 1 asks a quorum for the highest version, phase 2 stores
// (highest.TS+1, me, my op counter) at a quorum. Read: phase 1 asks a quorum and picks the
// highest version; with writeBack, phase 2 stores that version at a quorum
// before returning it.
//
// Why the write-back matters: without it, a read can return a value that only
// a minority holds (a write still in flight, or one whose writer timed out).
// A later read may then pick a quorum that misses that minority and return
// the older value. The first read made the new value visible, the second made
// it disappear: a new-old inversion, which no linearization allows. Writing
// it back to a quorum first guarantees every later quorum intersects a
// replica that has it.
type quorumClient struct {
	client
	s       *quorumStore
	req     Request
	phase   int
	replies int
	agree   bool
	best    Version
	seen    []reply // phase-1 replies in arrival order
}

type reply struct {
	from sim.NodeID
	ver  Version
}

func (c *quorumClient) Do(req Request, done func(Response)) {
	op := c.begin(done)
	c.req, c.phase, c.replies, c.agree = req, 1, 0, true
	c.best, c.seen = Version{}, nil
	c.broadcast(qGet{op, req.Key})
}

func (c *quorumClient) broadcast(msg any) {
	for _, r := range c.s.Replicas() {
		c.w.Send(c.id, r, msg)
	}
}

func (c *quorumClient) Receive(from sim.NodeID, msg any) {
	switch m := msg.(type) {
	case qGetResp:
		if !c.active(m.Op) || c.phase != 1 {
			return
		}
		if c.replies > 0 && m.Ver != c.best {
			c.agree = false
		}
		if c.best.Less(m.Ver) {
			c.best = m.Ver
		}
		c.seen = append(c.seen, reply{from, m.Ver})
		if c.replies++; c.replies < c.s.quorum() {
			return
		}
		switch {
		case c.req.Kind == history.Write:
			c.store(Version{TS: c.best.TS + 1, Writer: int(c.id), Seq: c.cur, Value: c.req.Value})
		case c.s.writeBack && !c.agree:
			c.store(c.best)
		case c.s.writeBack: // a whole quorum already holds best: nothing to write back
			c.finish(Response{OK: true, Value: c.best.Value, Node: -1})
		default: // read repair: fix stale replicas, but don't wait for it
			for _, r := range c.seen {
				if r.ver.Less(c.best) {
					c.w.Send(c.id, r.from, qPut{0, c.req.Key, c.best})
				}
			}
			c.finish(Response{OK: true, Value: c.best.Value, Node: -1})
		}
	case qPutResp:
		if !c.active(m.Op) || c.phase != 2 {
			return
		}
		if c.replies++; c.replies == c.s.quorum() {
			c.finish(Response{OK: true, Value: c.best.Value, Node: -1})
		}
	}
}

func (c *quorumClient) store(v Version) {
	c.phase, c.replies, c.best = 2, 0, v
	if c.req.Kind == history.Write && c.s.opt.CrashRate > 0 && c.w.Rand().Float64() < c.s.opt.CrashRate {
		// Crash mid-write: one replica gets the new version, then silence.
		// The operation times out and its outcome is unknown.
		reps := c.s.Replicas()
		c.w.Send(c.id, reps[c.w.Rand().Intn(len(reps))], qPut{c.cur, c.req.Key, v})
		c.phase = 0
		return
	}
	c.broadcast(qPut{c.cur, c.req.Key, v})
}
