package crdt

import (
	"fmt"
	"math/rand"
	"testing"
)

// lattice is what the merge-law properties need from a CRDT.
type lattice[T any] struct {
	gen   func(r *rand.Rand) [3]T // the replica states of one random execution
	merge func(a, b T) T
	equal func(a, b T) bool
}

// checkLaws asserts that Merge is a join: commutative, associative and
// idempotent, on many randomly generated reachable states.
func checkLaws[T any](t *testing.T, l lattice[T]) {
	t.Helper()
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		s := l.gen(r)
		a, b, c := s[0], s[1], s[2]
		if !l.equal(l.merge(a, b), l.merge(b, a)) {
			t.Fatalf("not commutative:\n a=%v\n b=%v", a, b)
		}
		if !l.equal(l.merge(l.merge(a, b), c), l.merge(a, l.merge(b, c))) {
			t.Fatalf("not associative:\n a=%v\n b=%v\n c=%v", a, b, c)
		}
		if !l.equal(l.merge(a, a), a) {
			t.Fatalf("not idempotent: a=%v", a)
		}
		// Merging is also an inflation: merging in more state never loses any.
		if ab := l.merge(a, b); !l.equal(l.merge(ab, a), ab) {
			t.Fatalf("merge result does not dominate its input: a=%v", a)
		}
	}
}

var nodes = []string{"a", "b", "c"}

// replay builds states the way replicas do: random local updates on three
// replicas with random merges in between. Laws are checked on states of the
// same execution; states from unrelated executions could reuse the same
// unique tag for different elements, which no real system produces.
func replay[T any](r *rand.Rand, fresh func() T, update func(r *rand.Rand, node string, s T) T, merge func(a, b T) T) [3]T {
	reps := []T{fresh(), fresh(), fresh()}
	for step := r.Intn(20); step >= 0; step-- {
		i := r.Intn(3)
		if r.Intn(4) == 0 {
			reps[i] = merge(reps[i], reps[r.Intn(3)])
		} else {
			reps[i] = update(r, nodes[i], reps[i])
		}
	}
	return [3]T(reps)
}

func TestGCounterLaws(t *testing.T) {
	checkLaws(t, lattice[GCounter]{
		gen: func(r *rand.Rand) [3]GCounter {
			return replay(r, func() GCounter { return GCounter{} },
				func(r *rand.Rand, n string, s GCounter) GCounter { s.Inc(n, uint64(r.Intn(5))+1); return s },
				GCounter.Merge)
		},
		merge: GCounter.Merge, equal: GCounter.Equal,
	})
}

func TestPNCounterLaws(t *testing.T) {
	checkLaws(t, lattice[PNCounter]{
		gen: func(r *rand.Rand) [3]PNCounter {
			return replay(r, NewPNCounter,
				func(r *rand.Rand, n string, s PNCounter) PNCounter { s.Add(n, r.Intn(7)-3); return s },
				PNCounter.Merge)
		},
		merge: PNCounter.Merge, equal: PNCounter.Equal,
	})
}

func TestORSetLaws(t *testing.T) {
	checkLaws(t, lattice[ORSet[int]]{
		gen: func(r *rand.Rand) [3]ORSet[int] {
			return replay(r, NewORSet[int],
				func(r *rand.Rand, n string, s ORSet[int]) ORSet[int] {
					if r.Intn(3) == 0 {
						s.Remove(r.Intn(4))
					} else {
						s.Add(n, r.Intn(4))
					}
					return s
				}, ORSet[int].Merge)
		},
		merge: ORSet[int].Merge, equal: ORSet[int].Equal,
	})
}

func TestLWWRegisterLaws(t *testing.T) {
	ts := map[string]int64{}
	checkLaws(t, lattice[LWWRegister[int]]{
		gen: func(r *rand.Rand) [3]LWWRegister[int] {
			return replay(r, func() LWWRegister[int] { return LWWRegister[int]{} },
				func(r *rand.Rand, n string, s LWWRegister[int]) LWWRegister[int] {
					ts[n] += int64(r.Intn(3)) + 1 // (ts, node) identifies one write
					return s.Set(r.Intn(100), ts[n], n)
				}, LWWRegister[int].Merge)
		},
		merge: LWWRegister[int].Merge, equal: LWWRegister[int].Equal,
	})
}

// Replicas that apply different updates and then exchange state in a random
// order, with duplicates, all reach the same state.
func TestPNCounterConvergesUnderAnyDeliveryOrder(t *testing.T) {
	for seed := int64(0); seed < 50; seed++ {
		r := rand.New(rand.NewSource(seed))
		reps := []PNCounter{NewPNCounter(), NewPNCounter(), NewPNCounter()}
		want := 0
		for i := 0; i < 30; i++ {
			d := r.Intn(5) - 2
			reps[i%3].Add(nodes[i%3], d)
			want += d
		}
		for i := 0; i < 40; i++ {
			from, to := r.Intn(3), r.Intn(3)
			reps[to] = reps[to].Merge(reps[from])
		}
		for i := range reps { // final full exchange
			for j := range reps {
				reps[i] = reps[i].Merge(reps[j])
			}
		}
		for i, rep := range reps {
			if !rep.Equal(reps[0]) || rep.Value() != want {
				t.Fatalf("seed %d: replica %d value %d, want %d", seed, i, rep.Value(), want)
			}
		}
	}
}

func TestORSetAddWinsOverConcurrentRemove(t *testing.T) {
	a, b := NewORSet[string](), NewORSet[string]()
	a.Add("a", "milk")
	b = b.Merge(a)     // b observes milk
	b.Remove("milk")   // b removes the copy it saw...
	a.Add("a", "milk") // ...while a concurrently adds milk again
	ab, ba := a.Merge(b), b.Merge(a)
	if !ab.Contains("milk") || !ba.Contains("milk") {
		t.Fatal("the concurrent add should win")
	}
	b2 := ba
	b2.Remove("milk") // a remove that has observed every add does remove it
	if b2.Merge(a).Contains("milk") {
		t.Fatal("an observed remove should stick")
	}
}

func TestLWWRegisterKeepsHighestTimestampNotLatestWrite(t *testing.T) {
	var r LWWRegister[string]
	r = r.Set("written first, clock ahead", 200, "a")
	r = r.Set("written second, clock behind", 150, "b")
	if got := fmt.Sprint(r.Value); got != "written first, clock ahead" {
		t.Fatalf("got %q", got)
	}
}
