package check

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	"github.com/PrakashLalwani/consistency-lab/history"
)

// DefaultBudget caps how many distinct search states a check may visit.
const DefaultBudget = 2_000_000

// CheckLinearizable decides whether the history is linearizable as a set of
// read/write registers.
//
// Linearizability is local (Herlihy & Wing): a history is linearizable iff
// the sub-history of every object is. So each key is checked on its own,
// which keeps the search small.
//
// The search is the Wing & Gong algorithm with Lowe's memoisation (the
// approach Porcupine and Knossos use): repeatedly pick an operation that
// could take effect next — one whose invocation is not after the earliest
// return among the remaining operations — apply it to a sequential register,
// and backtrack on a mismatched read. A (set of linearized ops, register
// value) pair that already failed is never explored again.
func CheckLinearizable(h *history.History) Result {
	byKey := map[string][]history.Op{}
	var keys []string
	for _, o := range prune(registerOps(h)) {
		if _, ok := byKey[o.Key]; !ok {
			keys = append(keys, o.Key)
		}
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	sort.Strings(keys)
	for _, k := range keys {
		switch linearizable(byKey[k], DefaultBudget) {
		case Unknown:
			return Result{Property: Linearizable, Verdict: Unknown,
				Detail: fmt.Sprintf("search budget exhausted on key %q", k)}
		case Fail:
			witness := shrink(byKey[k], func(ops []history.Op) bool {
				return linearizable(ops, DefaultBudget) == Fail
			})
			return Result{Property: Linearizable, Verdict: Fail, Counterexample: witness,
				Detail: fmt.Sprintf("key %q: no single order of these %d ops respects both "+
					"real-time order and register semantics", k, len(witness))}
		}
	}
	return pass(Linearizable)
}

const never = math.MaxInt64 // return time of an indeterminate operation

func linearizable(ops []history.Op, budget int) Verdict {
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
	ret := make([]int64, len(ops))
	required := 0
	for i, o := range ops {
		ret[i] = never
		if o.Status == history.OK {
			ret[i] = o.Return
			required++
		}
	}
	s := searcher{memo: map[string]bool{}, budget: budget}
	done := make(bitset, (len(ops)+63)/64)
	var dfs func(state int, left int) bool
	dfs = func(state int, left int) bool {
		if left == 0 {
			return true // every completed op placed; leftovers are timed-out writes
		}
		if !s.visit(done.key(state)) {
			return false
		}
		minRet := int64(never)
		for i := range ops {
			if !done.has(i) && ret[i] < minRet {
				minRet = ret[i]
			}
		}
		var cands []int
		for i, o := range ops {
			if done.has(i) || o.Call > minRet {
				continue // something else finished before o began, so it must go first
			}
			if o.Kind == history.Read && o.Value == state {
				cands = []int{i} // a matching read can always go now: no branching needed
				break
			}
			if o.Kind == history.Write {
				cands = append(cands, i)
			}
		}
		for _, i := range cands {
			o := ops[i]
			next, req := state, 0
			if o.Kind == history.Write {
				next = o.Value
			}
			if o.Status == history.OK {
				req = 1
			}
			done.set(i, true)
			ok := dfs(next, left-req)
			done.set(i, false)
			if ok {
				return true
			}
		}
		return false
	}
	return s.verdict(dfs(history.Initial, required))
}

// CheckSequential decides whether the history is sequentially consistent
// (Lamport 1979): some total order of all operations, over all keys, that
// respects each process's program order and register semantics. Real time
// between different processes is ignored.
//
// Unlike linearizability, sequential consistency is not local: every key can
// be sequentially consistent on its own while the whole history is not (the
// store-buffer litmus test in the tests), so the search runs over all keys at
// once. Program order makes the search cheap: the state is just how far each
// process has got, plus the current value of every key.
func CheckSequential(h *history.History) Result {
	if CheckLinearizable(h).Verdict == Pass {
		// A linearization is itself a valid sequential order.
		return Result{Property: Sequential, Verdict: Pass, Detail: "implied: the history is linearizable"}
	}
	ops := prune(registerOps(h))
	v := sequential(ops, DefaultBudget)
	switch v {
	case Unknown:
		return Result{Property: Sequential, Verdict: Unknown, Detail: "search budget exhausted"}
	case Fail:
		witness := shrink(ops, func(o []history.Op) bool { return sequential(o, DefaultBudget) == Fail })
		return Result{Property: Sequential, Verdict: Fail, Counterexample: witness,
			Detail: fmt.Sprintf("no interleaving of these %d ops that keeps each process's "+
				"program order explains every read", len(witness))}
	}
	return pass(Sequential)
}

func sequential(ops []history.Op, budget int) Verdict {
	procs := map[int][]history.Op{}
	var pids []int
	keyIdx := map[string]int{}
	for _, o := range ops {
		if _, ok := procs[o.Process]; !ok {
			pids = append(pids, o.Process)
		}
		procs[o.Process] = append(procs[o.Process], o)
		if _, ok := keyIdx[o.Key]; !ok {
			keyIdx[o.Key] = len(keyIdx)
		}
	}
	sort.Ints(pids)
	seqs := make([][]history.Op, len(pids))
	for i, p := range pids {
		seqs[i] = procs[p]
		sort.SliceStable(seqs[i], func(a, b int) bool { return seqs[i][a].Call < seqs[i][b].Call })
	}
	pos := make([]int, len(seqs))
	state := make([]int, len(keyIdx))
	s := searcher{memo: map[string]bool{}, budget: budget}
	var dfs func() bool
	dfs = func() bool {
		finished := true
		for i := range seqs {
			finished = finished && pos[i] == len(seqs[i])
		}
		if finished {
			return true
		}
		if !s.visit(encode(pos, state)) {
			return false
		}
		// Try the op that finished earliest first: real-time order is usually
		// close to a valid one.
		var cands []int
		for i := range seqs {
			if pos[i] == len(seqs[i]) {
				continue
			}
			o := seqs[i][pos[i]]
			if o.Kind == history.Read && o.Value == state[keyIdx[o.Key]] {
				cands = []int{i} // a matching read can always go now
				break
			}
			if o.Kind == history.Write {
				cands = append(cands, i)
			}
		}
		sort.SliceStable(cands, func(a, b int) bool {
			return doneAt(seqs[cands[a]][pos[cands[a]]]) < doneAt(seqs[cands[b]][pos[cands[b]]])
		})
		for _, i := range cands {
			o := seqs[i][pos[i]]
			k := keyIdx[o.Key]
			old := state[k]
			pos[i]++
			if o.Kind == history.Write {
				state[k] = o.Value
			}
			ok := dfs()
			state[k] = old
			if !ok && o.Status == history.Timeout { // an indeterminate write may never take effect
				ok = dfs()
			}
			pos[i]--
			if ok {
				return true
			}
		}
		return false
	}
	return s.verdict(dfs())
}

func doneAt(o history.Op) int64 {
	if o.Status == history.OK {
		return o.Return
	}
	return o.Call
}

// prune drops timed-out writes that no read observed. Leaving such a write
// out is never worse than including it (it can only make reads mismatch), so
// this shrinks the search without changing the answer.
func prune(ops []history.Op) []history.Op {
	read := map[int]bool{}
	for _, o := range ops {
		if o.Kind == history.Read {
			read[o.Value] = true
		}
	}
	var out []history.Op
	for _, o := range ops {
		if o.Status == history.OK || read[o.Value] {
			out = append(out, o)
		}
	}
	return out
}

type searcher struct {
	memo     map[string]bool
	budget   int
	exceeded bool
}

// visit reports whether the state is new (and within budget).
func (s *searcher) visit(key string) bool {
	if s.memo[key] {
		return false
	}
	if len(s.memo) >= s.budget {
		s.exceeded = true
		return false
	}
	s.memo[key] = true
	return true
}

func (s *searcher) verdict(found bool) Verdict {
	switch {
	case found:
		return Pass
	case s.exceeded:
		return Unknown
	default:
		return Fail
	}
}

type bitset []uint64

func (b bitset) has(i int) bool { return b[i/64]&(1<<(i%64)) != 0 }
func (b bitset) set(i int, v bool) {
	if v {
		b[i/64] |= 1 << (i % 64)
	} else {
		b[i/64] &^= 1 << (i % 64)
	}
}
func (b bitset) key(state int) string { return encode([]int(nil), append(toInts(b), state)) }

func toInts(b bitset) []int {
	out := make([]int, len(b))
	for i, w := range b {
		out[i] = int(w)
	}
	return out
}

func encode(a, b []int) string {
	buf := make([]byte, 0, 8*(len(a)+len(b)+1))
	for _, x := range a {
		buf = binary.AppendVarint(buf, int64(x))
	}
	buf = append(buf, '|')
	for _, x := range b {
		buf = binary.AppendVarint(buf, int64(x))
	}
	return string(buf)
}
