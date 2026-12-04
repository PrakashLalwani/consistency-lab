package kv

import (
	"testing"

	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

func setup(t *testing.T, mode Mode) (*sim.World, Store) {
	t.Helper()
	w := sim.New(sim.Config{Seed: 1, MinDelay: 1, MaxDelay: 5})
	s, err := New(mode, w, Options{Replicas: 3, Timeout: 100, AntiEntropy: 20})
	if err != nil {
		t.Fatal(err)
	}
	return w, s
}

// do runs one request to completion on the virtual clock.
func do(t *testing.T, w *sim.World, c Client, req Request) Response {
	t.Helper()
	var got *Response
	c.Do(req, func(r Response) { got = &r })
	w.RunWhile(func() bool { return got == nil }, w.Now()+1000)
	if got == nil {
		t.Fatal("request never completed")
	}
	return *got
}

func fixed(id sim.NodeID) Router { return func() sim.NodeID { return id } }

func TestEveryModeReadsBackAWrite(t *testing.T) {
	for _, m := range RegisterModes {
		w, s := setup(t, m)
		c := s.NewClient(100, fixed(1))
		w.Add(100, c)
		if r := do(t, w, c, Request{Kind: history.Write, Key: "x", Value: 7}); !r.OK {
			t.Fatalf("%s: write failed", m)
		}
		if r := do(t, w, c, Request{Kind: history.Read, Key: "x"}); !r.OK || r.Value != 7 {
			t.Fatalf("%s: read %+v, want 7", m, r)
		}
	}
}

// The lost update, step by step. Replica 2's clock runs 100ms fast and
// replica 1's 100ms slow. A client writes x=1 through replica 2, then (after
// it returned) x=2 through replica 1. The second write is later in real time
// and in the client's own program order, but carries the smaller timestamp,
// so every replica converges on x=1.
func TestLWWLosesTheLaterWriteUnderSkew(t *testing.T) {
	w, s := setup(t, Eventual)
	w.SetSkew(2, +100)
	w.SetSkew(1, -100)
	route := sim.NodeID(2)
	c := s.NewClient(100, func() sim.NodeID { return route })
	w.Add(100, c)
	w.RunUntil(500)
	do(t, w, c, Request{Kind: history.Write, Key: "x", Value: 1})
	w.RunUntil(w.Now() + 50)
	route = 1
	do(t, w, c, Request{Kind: history.Write, Key: "x", Value: 2})
	w.RunUntil(w.Now() + 200)
	if same, _ := s.Converged(); !same {
		t.Fatal("replicas should have converged")
	}
	if got := s.Final()["x"]; got != 1 {
		t.Fatalf("final x=%d; expected the later write (2) to be lost and x=1 to survive", got)
	}
}

// With session tokens a causal client that moves to a replica which has not
// yet received its write is made to wait instead of reading stale data.
func TestCausalSessionTokenWaitsForReplicaToCatchUp(t *testing.T) {
	w, s := setup(t, Causal)
	route := sim.NodeID(0)
	c := s.NewClient(100, func() sim.NodeID { return route })
	w.Add(100, c)
	w.Partition([]sim.NodeID{0, 100}, []sim.NodeID{1, 2})
	do(t, w, c, Request{Kind: history.Write, Key: "x", Value: 9})
	w.Heal()
	route = 1 // replica 1 has not seen x=9 yet
	if r := do(t, w, c, Request{Kind: history.Read, Key: "x"}); !r.OK || r.Value != 9 {
		t.Fatalf("read %+v, want 9 (never the stale initial value)", r)
	}
}
