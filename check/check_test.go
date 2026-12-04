package check

import (
	"testing"

	"github.com/PrakashLalwani/consistency-lab/history"
)

// hist builds histories by hand. ret < 0 means the op timed out.
type hist struct{ history.History }

func (h *hist) w(p int, key string, v int, call, ret int64) *hist {
	return h.op(p, history.Write, key, v, call, ret)
}
func (h *hist) r(p int, key string, v int, call, ret int64) *hist {
	return h.op(p, history.Read, key, v, call, ret)
}

func (h *hist) op(p int, k history.Kind, key string, v int, call, ret int64) *hist {
	id := h.Invoke(p, p, k, key, v, call)
	if ret < 0 {
		h.Fail(id)
	} else {
		h.Complete(id, v, -1, ret)
	}
	return h
}

func expect(t *testing.T, res Result, want Verdict) {
	t.Helper()
	if res.Verdict != want {
		t.Fatalf("%s: got %s, want %s\n%s", res.Property, res.Verdict, want, res)
	}
}

func TestLinearizableSimpleHistories(t *testing.T) {
	// Sequential history: trivially linearizable.
	expect(t, CheckLinearizable(&new(hist).w(1, "x", 1, 0, 10).r(2, "x", 1, 20, 30).History), Pass)

	// A read concurrent with a write may return either value.
	expect(t, CheckLinearizable(&new(hist).w(1, "x", 1, 0, 50).r(2, "x", 0, 10, 20).r(3, "x", 1, 10, 20).History), Pass)

	// Stale read: the write returned before the read began.
	h := new(hist).w(1, "x", 1, 0, 10).r(2, "x", 0, 20, 30)
	res := CheckLinearizable(&h.History)
	expect(t, res, Fail)
	if len(res.Counterexample) != 2 {
		t.Fatalf("counterexample should be the write and the stale read, got\n%s", res)
	}
}

func TestLinearizableTimedOutWriteMayOrMayNotTakeEffect(t *testing.T) {
	// Never observed: fine.
	expect(t, CheckLinearizable(&new(hist).w(1, "x", 1, 0, -1).r(2, "x", 0, 100, 110).History), Pass)
	// Observed long after the client gave up: also fine.
	expect(t, CheckLinearizable(&new(hist).w(1, "x", 1, 0, -1).r(2, "x", 1, 900, 910).History), Pass)
}

// The anomaly a quorum system without write-back produces: a read sees an
// in-flight write, a later read does not.
func TestNewOldInversionIsNotLinearizable(t *testing.T) {
	h := new(hist).
		w(1, "x", 1, 0, -1).  // write reaches one replica, then its client times out
		r(2, "x", 1, 10, 20). // a read whose quorum includes that replica
		r(3, "x", 0, 30, 40). // a later read whose quorum does not
		w(1, "y", 7, 0, 5)    // unrelated key, dropped by the shrinker
	res := CheckLinearizable(&h.History)
	expect(t, res, Fail)
	if len(res.Counterexample) != 3 {
		t.Fatalf("want a 3-op counterexample, got\n%s", res)
	}
	// Sequential consistency ignores real time, so it allows this history.
	expect(t, CheckSequential(&h.History), Pass)
}

// Store-buffer litmus test (Dekker): each process writes its own key then
// reads the other's, and both see the initial value. Every key on its own is
// fine, yet there is no single interleaving: sequential consistency is not
// a local property. Causal consistency allows it (the writes are concurrent).
func TestStoreBufferIsCausalButNotSequential(t *testing.T) {
	h := new(hist).
		w(1, "x", 1, 0, 10).r(1, "y", 0, 20, 30).
		w(2, "y", 2, 0, 10).r(2, "x", 0, 20, 30)
	expect(t, CheckSequential(&h.History), Fail)
	expect(t, CheckCausal(&h.History), Pass)
	expect(t, CheckLinearizable(&h.History), Fail)
}

func TestSequentialAllowsStaleReadsButRespectsProgramOrder(t *testing.T) {
	stale := new(hist).w(1, "x", 1, 0, 10).r(2, "x", 0, 50, 60)
	expect(t, CheckSequential(&stale.History), Pass)
	expect(t, CheckLinearizable(&stale.History), Fail)

	// p2 sees x=1 then x=0: no order puts the write both before and after.
	back := new(hist).w(1, "x", 1, 0, 10).r(2, "x", 1, 50, 60).r(2, "x", 0, 70, 80)
	expect(t, CheckSequential(&back.History), Fail)
}

func TestReadYourWrites(t *testing.T) {
	expect(t, CheckReadYourWrites(&new(hist).w(1, "x", 1, 0, 10).r(1, "x", 1, 20, 30).History), Pass)
	res := CheckReadYourWrites(&new(hist).w(1, "x", 1, 0, 10).r(1, "x", 0, 20, 30).History)
	expect(t, res, Fail)
	// Reading another client's older write after your own is also a violation.
	h := new(hist).w(2, "x", 5, 0, 10).r(1, "x", 5, 20, 30).w(1, "x", 6, 40, 50).r(1, "x", 5, 60, 70)
	expect(t, CheckReadYourWrites(&h.History), Fail)
	// Another client's view is not constrained by RYW.
	expect(t, CheckReadYourWrites(&new(hist).w(1, "x", 1, 0, 10).r(2, "x", 0, 20, 30).History), Pass)
}

func TestMonotonicReads(t *testing.T) {
	back := new(hist).w(2, "x", 1, 0, 10).r(1, "x", 1, 20, 30).r(1, "x", 0, 40, 50)
	expect(t, CheckMonotonicReads(&back.History), Fail)

	// A, B, A from two concurrent writers: whichever order they are in,
	// the reader went backwards once.
	flip := new(hist).w(2, "x", 1, 0, 10).w(3, "x", 2, 0, 10).
		r(1, "x", 1, 20, 30).r(1, "x", 2, 40, 50).r(1, "x", 1, 60, 70)
	expect(t, CheckMonotonicReads(&flip.History), Fail)

	ok := new(hist).w(2, "x", 1, 0, 10).r(1, "x", 0, 5, 8).r(1, "x", 1, 20, 30)
	expect(t, CheckMonotonicReads(&ok.History), Pass)
}

func TestCausalViolationThroughAChain(t *testing.T) {
	// p1 writes x=1 then y=2. p2 sees y=2, so x=1 is in its causal past,
	// yet p2 then reads the initial x.
	h := new(hist).w(1, "x", 1, 0, 10).w(1, "y", 2, 20, 30).
		r(2, "y", 2, 40, 50).r(2, "x", 0, 60, 70)
	res := CheckCausal(&h.History)
	expect(t, res, Fail)
	if len(res.Counterexample) != 4 {
		t.Fatalf("want the whole chain w(x) -> w(y) -> r(y) -> r(x), got\n%s", res)
	}
	// It is still sequentially consistent? No: p2's reads pin the order.
	expect(t, CheckSequential(&h.History), Fail)
	// And RYW holds: p2 never wrote anything.
	expect(t, CheckReadYourWrites(&h.History), Pass)
}

func TestThinAirRead(t *testing.T) {
	expect(t, CheckCausal(&new(hist).r(1, "x", 42, 0, 10).History), Fail)
}

func TestLostUpdate(t *testing.T) {
	// p1 writes 1 then 2; replicas converge on 1.
	h := new(hist).w(1, "x", 1, 0, 10).w(1, "x", 2, 20, 30)
	expect(t, CheckNoLostUpdates(&h.History, map[string]int{"x": 1}), Fail)
	expect(t, CheckNoLostUpdates(&h.History, map[string]int{"x": 2}), Pass)
	// Concurrent writes: either may win.
	c := new(hist).w(1, "x", 1, 0, 10).w(2, "x", 2, 0, 10)
	expect(t, CheckNoLostUpdates(&c.History, map[string]int{"x": 1}), Pass)
}
