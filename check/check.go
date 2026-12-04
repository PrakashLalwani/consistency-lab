// Package check decides, from a recorded History alone, which consistency
// properties a run satisfied. When a property fails, the checker returns the
// name of the property and a small counter-example taken from the history.
package check

import (
	"fmt"
	"strings"

	"github.com/PrakashLalwani/consistency-lab/history"
)

// Verdict of one check.
type Verdict uint8

const (
	Pass Verdict = iota
	Fail
	Unknown // search budget exhausted; neither proven nor refuted
	NotApplicable
)

func (v Verdict) String() string { return [...]string{"PASS", "FAIL", "????", "n/a "}[v] }

// Property names, used in output and tests.
const (
	Linearizable   = "linearizability"
	Sequential     = "sequential consistency"
	Causal         = "causal consistency"
	ReadYourWrites = "read-your-writes"
	MonotonicReads = "monotonic reads"
	NoLostUpdates  = "no lost updates"
	Convergence    = "convergence"
)

// Result of checking one property.
type Result struct {
	Property       string
	Verdict        Verdict
	Detail         string       // why it failed (or why it was not checked)
	Counterexample []history.Op // minimal ops from the history that witness the failure
}

func (r Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "  %s  %s", r.Verdict, r.Property)
	if r.Detail != "" {
		fmt.Fprintf(&b, "\n        %s", r.Detail)
	}
	if len(r.Counterexample) > 0 {
		b.WriteString("\n")
		b.WriteString(indent(history.Format(r.Counterexample)))
	}
	return b.String()
}

// indent shifts every line of s right by four spaces.
func indent(s string) string {
	return "    " + strings.ReplaceAll(strings.TrimRight(s, "\n"), "\n", "\n    ")
}

func pass(p string) Result { return Result{Property: p, Verdict: Pass} }

// registerOps returns the operations that constrain a register: completed
// reads and writes, plus timed-out writes (which may or may not have happened).
// Timed-out reads tell us nothing and are dropped.
func registerOps(h *history.History) []history.Op {
	var out []history.Op
	for _, o := range h.Ops {
		switch {
		case o.Kind == history.Write && o.Status != history.Pending:
			out = append(out, o)
		case o.Kind == history.Read && o.Status == history.OK:
			out = append(out, o)
		}
	}
	return out
}

// shrink greedily removes operations while bad() still holds, returning a
// small witness. Removing a write also removes the reads that observed it,
// otherwise every shrink would collapse into a trivial "read of a value
// nobody wrote".
func shrink(ops []history.Op, bad func([]history.Op) bool) []history.Op {
	cur := ops
	for changed := true; changed; {
		changed = false
		for i := 0; i < len(cur); i++ {
			victim := cur[i]
			var cand []history.Op
			for _, o := range cur {
				sameWrite := victim.Kind == history.Write && o.Kind == history.Read &&
					o.Key == victim.Key && o.Value == victim.Value
				if o.ID != victim.ID && !sameWrite {
					cand = append(cand, o)
				}
			}
			if bad(cand) {
				cur, changed = cand, true
				i--
			}
		}
	}
	return cur
}
