// Package crdt implements state-based CRDTs (convergent replicated data
// types). Each type's states form a join-semilattice: Merge is the join, so it
// is commutative, associative and idempotent. That is exactly what lets
// replicas exchange state in any order, any number of times, over a network
// that drops, delays and duplicates, and still end up equal once they have
// all seen the same updates. No coordination, no clocks for correctness.
//
// Merge never mutates its inputs; the update methods mutate the receiver.
package crdt

import "maps"

// GCounter is a grow-only counter: one non-decreasing count per replica.
// Merge takes the per-replica maximum; Value is the sum.
type GCounter map[string]uint64

func (g GCounter) Inc(node string, n uint64) { g[node] += n }

func (g GCounter) Value() (v uint64) {
	for _, n := range g {
		v += n
	}
	return
}

func (g GCounter) Merge(o GCounter) GCounter {
	out := maps.Clone(g)
	if out == nil {
		out = GCounter{}
	}
	for k, n := range o {
		out[k] = max(out[k], n)
	}
	return out
}

func (g GCounter) Equal(o GCounter) bool { return maps.Equal(g, o) }

// PNCounter supports decrements with two G-Counters: increments and
// decrements. A single per-replica integer would not work: max() of a value
// that went down is not the newer value.
type PNCounter struct{ P, N GCounter }

func NewPNCounter() PNCounter { return PNCounter{GCounter{}, GCounter{}} }

func (c PNCounter) Add(node string, delta int) {
	if delta >= 0 {
		c.P.Inc(node, uint64(delta))
	} else {
		c.N.Inc(node, uint64(-delta))
	}
}

func (c PNCounter) Value() int { return int(c.P.Value()) - int(c.N.Value()) }

func (c PNCounter) Merge(o PNCounter) PNCounter {
	return PNCounter{c.P.Merge(o.P), c.N.Merge(o.N)}
}

func (c PNCounter) Equal(o PNCounter) bool { return c.P.Equal(o.P) && c.N.Equal(o.N) }

// Tag uniquely identifies one Add.
type Tag struct {
	Node string
	Seq  uint64
}

// ORSet is an observed-remove set with add-wins semantics. Every Add gets a
// fresh tag; Remove tombstones only the tags its replica has observed. An Add
// concurrent with a Remove has a tag the Remove never saw, so it survives.
// Tombstones are never collected here; real implementations bound them with
// causal-stability tracking or delta-state designs.
type ORSet[E comparable] struct {
	Adds    map[Tag]E
	Removed map[Tag]bool
	Clock   map[string]uint64 // per-node tag counter
}

func NewORSet[E comparable]() ORSet[E] {
	return ORSet[E]{map[Tag]E{}, map[Tag]bool{}, map[string]uint64{}}
}

func (s ORSet[E]) Add(node string, e E) {
	s.Clock[node]++
	s.Adds[Tag{node, s.Clock[node]}] = e
}

func (s ORSet[E]) Remove(e E) {
	for t, x := range s.Adds {
		if x == e {
			s.Removed[t] = true
		}
	}
}

func (s ORSet[E]) Contains(e E) bool {
	for t, x := range s.Adds {
		if x == e && !s.Removed[t] {
			return true
		}
	}
	return false
}

// Elements returns the live elements (in no particular order).
func (s ORSet[E]) Elements() []E {
	seen := map[E]bool{}
	var out []E
	for t, x := range s.Adds {
		if !s.Removed[t] && !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	return out
}

func (s ORSet[E]) Merge(o ORSet[E]) ORSet[E] {
	out := ORSet[E]{maps.Clone(s.Adds), maps.Clone(s.Removed), GCounter(s.Clock).Merge(o.Clock)}
	if out.Adds == nil {
		out.Adds = map[Tag]E{}
	}
	if out.Removed == nil {
		out.Removed = map[Tag]bool{}
	}
	maps.Copy(out.Adds, o.Adds)
	maps.Copy(out.Removed, o.Removed)
	return out
}

func (s ORSet[E]) Equal(o ORSet[E]) bool {
	return maps.Equal(s.Adds, o.Adds) && maps.Equal(s.Removed, o.Removed) && maps.Equal(s.Clock, o.Clock)
}

// LWWRegister keeps the value with the highest (timestamp, node) pair.
// It converges, but which write survives depends on the timestamps; with
// physical clocks, skew decides. Use it where losing a concurrent write is
// acceptable (a profile picture), not for read-modify-write (a counter).
type LWWRegister[V comparable] struct {
	Value V
	TS    int64
	Node  string
}

func (r LWWRegister[V]) newer(o LWWRegister[V]) bool {
	return r.TS > o.TS || (r.TS == o.TS && r.Node > o.Node)
}

// Set returns the register after writing v at (ts, node).
func (r LWWRegister[V]) Set(v V, ts int64, node string) LWWRegister[V] {
	return r.Merge(LWWRegister[V]{v, ts, node})
}

func (r LWWRegister[V]) Merge(o LWWRegister[V]) LWWRegister[V] {
	if o.newer(r) {
		return o
	}
	return r
}

func (r LWWRegister[V]) Equal(o LWWRegister[V]) bool { return r == o }
