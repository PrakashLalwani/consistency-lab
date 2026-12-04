package check

import (
	"fmt"
	"sort"

	"github.com/PrakashLalwani/consistency-lab/history"
)

// causalGraph is the causal order a client can observe:
//
//	co = (program order ∪ reads-from)+
//
// Program order links consecutive ops of one process. Reads-from links a write
// to every read that returned its (unique) value.
type causalGraph struct {
	ops    []history.Op
	succ   [][]int
	reach  [][]bool    // reach[a][b]: a happens-before b
	writer map[int]int // value -> index of the write that wrote it
	byProc map[int][]int
}

func newCausalGraph(h *history.History) (*causalGraph, *Result) {
	g := &causalGraph{ops: registerOps(h), writer: map[int]int{}, byProc: map[int][]int{}}
	sort.SliceStable(g.ops, func(i, j int) bool { return g.ops[i].Call < g.ops[j].Call })
	n := len(g.ops)
	g.succ = make([][]int, n)
	for i, o := range g.ops {
		if o.Kind == history.Write {
			g.writer[o.Value] = i
		}
		g.byProc[o.Process] = append(g.byProc[o.Process], i)
	}
	for _, idx := range g.procs() {
		for k := 1; k < len(idx); k++ {
			g.succ[idx[k-1]] = append(g.succ[idx[k-1]], idx[k])
		}
	}
	for i, o := range g.ops {
		if o.Kind != history.Read || o.Value == history.Initial {
			continue
		}
		w, ok := g.writer[o.Value]
		if !ok || g.ops[w].Key != o.Key {
			return nil, &Result{Property: Causal, Verdict: Fail, Counterexample: []history.Op{o},
				Detail: "thin-air read: returned a value no write to this key produced"}
		}
		g.succ[w] = append(g.succ[w], i)
	}
	g.reach = make([][]bool, n)
	for i := range g.ops {
		g.reach[i] = make([]bool, n)
		stack := append([]int(nil), g.succ[i]...)
		for len(stack) > 0 {
			x := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if !g.reach[i][x] {
				g.reach[i][x] = true
				stack = append(stack, g.succ[x]...)
			}
		}
	}
	return g, nil
}

// procs returns each process's op indices, processes in id order.
func (g *causalGraph) procs() [][]int {
	ids := make([]int, 0, len(g.byProc))
	for p := range g.byProc {
		ids = append(ids, p)
	}
	sort.Ints(ids)
	out := make([][]int, len(ids))
	for i, p := range ids {
		out[i] = g.byProc[p]
	}
	return out
}

// path returns the ops on a shortest causal chain from a to b (inclusive).
func (g *causalGraph) path(a, b int) []history.Op {
	prev := map[int]int{a: -1}
	queue := []int{a}
	for len(queue) > 0 {
		x := queue[0]
		queue = queue[1:]
		if x == b {
			break
		}
		for _, y := range g.succ[x] {
			if _, seen := prev[y]; !seen {
				prev[y] = x
				queue = append(queue, y)
			}
		}
	}
	var out []history.Op
	for x := b; x != -1; x = prev[x] {
		out = append([]history.Op{g.ops[x]}, out...)
	}
	return out
}

// source returns the index of the write a read observed, or -1 for Initial.
func (g *causalGraph) source(r int) int {
	if g.ops[r].Value == history.Initial {
		return -1
	}
	return g.writer[g.ops[r].Value]
}

// overwritten reports whether read r returned something causally older than
// write w to the same key: the initial value, or a write that happens-before w.
func (g *causalGraph) overwritten(r, w int) bool {
	src := g.source(r)
	return src != w && (src == -1 || g.reach[src][w])
}

// CheckCausal checks causal consistency on registers using the bad patterns
// of Bouajjani, Enea, Guerraoui & Hamza (POPL 2017): a cycle in the causal
// order, a read from thin air, or a read that returns a write (or the initial
// value) when a newer write to the same key is already in the read's causal
// past ("WriteCORead" / "WriteCOInitRead").
func CheckCausal(h *history.History) Result {
	g, bad := newCausalGraph(h)
	if bad != nil {
		return *bad
	}
	for i := range g.ops {
		if g.reach[i][i] {
			return Result{Property: Causal, Verdict: Fail, Counterexample: g.path(i, i),
				Detail: "cyclic causal order: an operation causally depends on itself"}
		}
	}
	for r, o := range g.ops {
		if o.Kind != history.Read {
			continue
		}
		for w, ow := range g.ops {
			if ow.Kind == history.Write && ow.Key == o.Key && g.reach[w][r] && g.overwritten(r, w) {
				return Result{Property: Causal, Verdict: Fail, Counterexample: g.witness(r, w),
					Detail: fmt.Sprintf("read returned %s, but write %d to %q causally precedes "+
						"the read and supersedes it", describe(o.Value), ow.Value, o.Key)}
			}
		}
	}
	return pass(Causal)
}

// witness: the write the read observed (if any), then the chain from the
// newer write to the read.
func (g *causalGraph) witness(r, w int) []history.Op {
	var out []history.Op
	if src := g.source(r); src >= 0 {
		out = append(out, g.ops[src])
	}
	return append(out, g.path(w, r)...)
}

// CheckReadYourWrites: once a process has written a key, its later reads of
// that key return that write or something newer (Terry et al., 1994).
// "Older" means the initial value or a write that causally precedes it.
func CheckReadYourWrites(h *history.History) Result {
	g, _ := newCausalGraph(h)
	if g == nil {
		return Result{Property: ReadYourWrites, Verdict: NotApplicable, Detail: "history has a thin-air read"}
	}
	for _, idx := range g.procs() {
		last := map[string]int{} // key -> this process's latest write
		for _, i := range idx {
			o := g.ops[i]
			if o.Kind == history.Write {
				last[o.Key] = i
				continue
			}
			if w, ok := last[o.Key]; ok && g.overwritten(i, w) {
				return Result{Property: ReadYourWrites, Verdict: Fail, Counterexample: g.witness(i, w),
					Detail: fmt.Sprintf("p%d wrote %d to %q, then read back %s",
						o.Process, g.ops[w].Value, o.Key, describe(o.Value))}
			}
		}
	}
	return pass(ReadYourWrites)
}

// CheckMonotonicReads: a process's successive reads of a key never go back
// in time. With unique values that shows up three ways: returning to the
// initial value, returning a write that causally precedes one already seen,
// or flip-flopping A, B, A (a version cannot come back once superseded).
func CheckMonotonicReads(h *history.History) Result {
	g, _ := newCausalGraph(h)
	if g == nil {
		return Result{Property: MonotonicReads, Verdict: NotApplicable, Detail: "history has a thin-air read"}
	}
	for _, idx := range g.procs() {
		seen := map[string][]int{} // key -> reads so far, in program order
		for _, i := range idx {
			o := g.ops[i]
			if o.Kind != history.Read {
				continue
			}
			for _, prev := range seen[o.Key] {
				p := g.ops[prev]
				src := g.source(prev)
				went := src >= 0 && g.overwritten(i, src)
				if !went {
					went = p.Value != o.Value && flipped(g, seen[o.Key], prev, o.Value)
				}
				if went {
					return Result{Property: MonotonicReads, Verdict: Fail,
						Counterexample: []history.Op{p, o},
						Detail: fmt.Sprintf("p%d read %d from %q, then later read the older %s",
							o.Process, p.Value, o.Key, describe(o.Value))}
				}
			}
			seen[o.Key] = append(seen[o.Key], i)
		}
	}
	return pass(MonotonicReads)
}

// flipped: some read before prev already returned v, so v -> prev's value -> v.
func flipped(g *causalGraph, reads []int, prev int, v int) bool {
	for _, r := range reads {
		if r == prev {
			return false
		}
		if g.ops[r].Value == v {
			return true
		}
	}
	return false
}

// CheckNoLostUpdates compares the state replicas converged to with the
// causal order. If the surviving value for a key was written causally before
// another acknowledged write to that key, that acknowledged write was lost:
// the conflict resolution contradicted causality. This is the classic
// last-writer-wins-on-wall-clocks failure.
func CheckNoLostUpdates(h *history.History, final map[string]int) Result {
	g, _ := newCausalGraph(h)
	if g == nil {
		return Result{Property: NoLostUpdates, Verdict: NotApplicable, Detail: "history has a thin-air read"}
	}
	keys := make([]string, 0, len(final))
	for k := range final {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := final[k]
		src, known := g.writer[v]
		for w, o := range g.ops {
			if o.Kind != history.Write || o.Key != k || o.Status != history.OK || o.Value == v {
				continue
			}
			if v == history.Initial || (known && g.reach[src][w]) {
				var ce []history.Op
				if known {
					ce = g.path(src, w)
				} else {
					ce = []history.Op{o}
				}
				return Result{Property: NoLostUpdates, Verdict: Fail, Counterexample: ce,
					Detail: fmt.Sprintf("replicas settled on %q = %s, discarding the acknowledged, "+
						"causally later write %d", k, describe(v), o.Value)}
			}
		}
	}
	return pass(NoLostUpdates)
}

func describe(v int) string {
	if v == history.Initial {
		return "the initial value"
	}
	return fmt.Sprint(v)
}
