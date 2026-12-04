package lab

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/PrakashLalwani/consistency-lab/check"
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/kv"
)

// These tests are the experiments. Each asserts a claim from the README.

func run(t *testing.T, mode kv.Mode, faults string, seed int64) *Report {
	t.Helper()
	f, err := ParseFaults(faults)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := Run(NewConfig(mode, f, seed))
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func mustHold(t *testing.T, rep *Report, properties ...string) {
	t.Helper()
	for _, p := range properties {
		if res := rep.Result(p); res.Verdict != check.Pass {
			t.Errorf("mode=%s faults=%s seed=%d: %s should hold, got\n%s",
				rep.Config.Mode, rep.Config.Faults, rep.Config.Seed, p, res)
		}
	}
}

// firstViolation returns the first seed in 1..n whose run violates property.
func firstViolation(t *testing.T, mode kv.Mode, faults, property string, n int64) (*Report, bool) {
	t.Helper()
	for s := int64(1); s <= n; s++ {
		if rep := run(t, mode, faults, s); rep.Result(property).Verdict == check.Fail {
			return rep, true
		}
	}
	return nil, false
}

var faultSets = []string{"none", "partition", "skew", "lossy", "crash", "all"}

func TestQuorumWithWriteBackIsLinearizableUnderAllFaults(t *testing.T) {
	for _, f := range faultSets {
		for s := int64(1); s <= 15; s++ {
			mustHold(t, run(t, kv.Quorum, f, s), check.Linearizable, check.Sequential,
				check.Causal, check.ReadYourWrites, check.MonotonicReads, check.NoLostUpdates)
		}
	}
}

func TestQuorumLosesAvailabilityOnlyOnTheMinoritySide(t *testing.T) {
	for s := int64(1); s <= 10; s++ {
		rep := run(t, kv.Quorum, "partition", s)
		minOK, min, majOK, maj := rep.Availability()
		if min == 0 || minOK != 0 {
			t.Errorf("seed %d: minority client completed %d/%d ops during the partition, want 0", s, minOK, min)
		}
		if majOK != maj {
			t.Errorf("seed %d: majority side completed %d/%d ops, want all", s, majOK, maj)
		}
	}
}

// Same quorums, no synchronous write-back: a read can return a value only one
// replica holds (here, from a writer that crashed mid-write) and a later read
// can miss it. ABD on the very same seed stays linearizable.
func TestQuorumWithoutWriteBackIsNotLinearizable(t *testing.T) {
	rep, found := firstViolation(t, kv.QuorumRR, "crash", check.Linearizable, 100)
	if !found {
		t.Fatal("expected a new-old inversion within 100 seeds")
	}
	ce := rep.Result(check.Linearizable).Counterexample
	var timedOutWrites, reads int
	for _, o := range ce {
		if o.Kind == history.Write && o.Status == history.Timeout {
			timedOutWrites++
		}
		if o.Kind == history.Read {
			reads++
		}
	}
	if len(ce) > 4 || timedOutWrites == 0 || reads < 2 {
		t.Errorf("expected a small new-old inversion witness, got\n%s", rep.Result(check.Linearizable))
	}
	mustHold(t, run(t, kv.Quorum, "crash", rep.Config.Seed), check.Linearizable)
}

func TestSequentialModeIsSequentialButNotLinearizable(t *testing.T) {
	for _, f := range faultSets {
		for s := int64(1); s <= 10; s++ {
			mustHold(t, run(t, kv.Sequential, f, s), check.Sequential, check.Causal,
				check.ReadYourWrites, check.MonotonicReads, check.NoLostUpdates, check.Convergence)
		}
	}
	if _, found := firstViolation(t, kv.Sequential, "partition", check.Linearizable, 20); !found {
		t.Fatal("a lagging home replica should serve a stale read under partition")
	}
}

func TestCausalModePreservesCausality(t *testing.T) {
	for _, f := range faultSets {
		for s := int64(1); s <= 15; s++ {
			mustHold(t, run(t, kv.Causal, f, s), check.Causal, check.ReadYourWrites,
				check.MonotonicReads, check.NoLostUpdates, check.Convergence)
		}
	}
	if _, found := firstViolation(t, kv.Causal, "none", check.Linearizable, 10); !found {
		t.Fatal("causal consistency is weaker than linearizability; expected a stale read")
	}
}

func TestEventualWithoutSessionsViolatesReadYourWrites(t *testing.T) {
	rep, found := firstViolation(t, kv.Eventual, "none", check.ReadYourWrites, 10)
	if !found {
		t.Fatal("expected a client to miss its own write on another replica")
	}
	// Session tokens fix exactly this, on the same seed.
	mustHold(t, run(t, kv.Causal, "none", rep.Config.Seed), check.ReadYourWrites)
}

func TestLWWUnderClockSkewLosesUpdates(t *testing.T) {
	rep, found := firstViolation(t, kv.Eventual, "skew", check.NoLostUpdates, 20)
	if !found {
		t.Fatal("expected a causally later write to lose to a fast clock")
	}
	mustHold(t, rep, check.Convergence) // it converges, just to the wrong value
	for s := int64(1); s <= 20; s++ {
		mustHold(t, run(t, kv.Eventual, "none", s), check.NoLostUpdates)
	}
}

func TestCRDTsConvergeAfterHeal(t *testing.T) {
	naiveLost := false
	for _, f := range faultSets {
		for s := int64(1); s <= 10; s++ {
			rep := run(t, CRDT, f, s)
			mustHold(t, rep, check.Convergence, check.NoLostUpdates+" (PN-Counter)",
				"acknowledged adds survive (OR-Set)")
			naiveLost = naiveLost ||
				rep.Result(check.NoLostUpdates+" (LWW read-modify-write counter)").Verdict == check.Fail
		}
	}
	if !naiveLost {
		t.Fatal("a read-modify-write counter on an LWW register should lose increments")
	}
}

func TestRunsAreReproducible(t *testing.T) {
	for _, m := range Modes {
		a, b := run(t, m, "all", 42), run(t, m, "all", 42)
		if !reflect.DeepEqual(a.History, b.History) {
			t.Fatalf("%s: same seed, different history", m)
		}
		var pa, pb bytes.Buffer
		a.Print(&pa, true)
		b.Print(&pb, true)
		if pa.String() != pb.String() {
			t.Fatalf("%s: same seed, different report", m)
		}
	}
}

func TestUnknownModeAndFault(t *testing.T) {
	if _, err := Run(NewConfig("nope", Faults{}, 1)); err == nil {
		t.Error("unknown mode should fail")
	}
	if _, err := ParseFaults("partition,meteor"); err == nil {
		t.Error("unknown fault should fail")
	}
}
