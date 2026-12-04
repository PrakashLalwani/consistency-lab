package lab

import (
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/PrakashLalwani/consistency-lab/check"
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/kv"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// Print writes a human-readable summary: setup, availability, latency,
// network counters, and the verdict for every property.
func (r *Report) Print(out io.Writer, verbose bool) {
	c := r.Config
	fmt.Fprintf(out, "consistency-lab  mode=%s  faults=%s  seed=%d\n", c.Mode, c.Faults, c.Seed)
	fmt.Fprintf(out, "%d replicas, %d clients x %d ops", c.Replicas, c.Clients, c.Ops)
	if c.Faults.Partition {
		fmt.Fprintf(out, ", partition {r0 c0} | {rest} from %dms to %dms", PartitionStart, PartitionEnd)
	}
	if c.Faults.Skew {
		fmt.Fprintf(out, ", clock skew %v ms", r.Skews)
	}
	fmt.Fprintln(out)

	ok, timedOut, _ := r.History.Count()
	fmt.Fprintf(out, "\nhistory: %d ops, %d ok, %d timed out\n", len(r.History.Ops), ok, timedOut)
	mOK, m, jOK, j := r.Availability()
	when := "whole run"
	if c.Faults.Partition {
		when = "during partition"
	}
	fmt.Fprintf(out, "availability (%s): c0 %s, other clients %s\n", when, ratio(mOK, m), ratio(jOK, j))
	fmt.Fprintf(out, "latency of ok ops (virtual ms): reads %s, updates %s\n",
		summarise(r.Latencies(true)), summarise(r.Latencies(false)))
	fmt.Fprintf(out, "messages: %d sent, %d delivered, %d dropped, %d cut by partition\n",
		r.Net.Sent, r.Net.Delivered, r.Net.Dropped, r.Net.Partitioned)
	fmt.Fprintf(out, "final state: %s\n", formatFinal(r.Final))

	if verbose {
		fmt.Fprintf(out, "\nhistory:\n%s", history.Format(r.History.Ops))
	}
	fmt.Fprintln(out, "\nverdicts:")
	for _, res := range r.Results {
		fmt.Fprintln(out, res)
	}
}

func summarise(lat []sim.Time) string {
	if len(lat) == 0 {
		return "-"
	}
	var sum sim.Time
	for _, l := range lat {
		sum += l
	}
	return fmt.Sprintf("mean %.1f max %d", float64(sum)/float64(len(lat)), lat[len(lat)-1])
}

func ratio(a, b int) string {
	if b == 0 {
		return "-"
	}
	return fmt.Sprintf("%d/%d ok (%.0f%%)", a, b, 100*float64(a)/float64(b))
}

func formatFinal(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

// MatrixRow summarises many seeds of one mode under one set of faults:
// for each property, how many seeds violated it, and the first such seed.
type MatrixRow struct {
	Mode      kv.Mode
	Faults    Faults
	Seeds     int
	Violated  map[string]int
	FirstSeed map[string]int64
	Unknown   map[string]int
}

// Matrix runs seeds 1..seeds for every mode and fault set.
func Matrix(modes []kv.Mode, faults []Faults, seeds int) ([]MatrixRow, error) {
	var rows []MatrixRow
	for _, m := range modes {
		for _, f := range faults {
			row := MatrixRow{Mode: m, Faults: f, Seeds: seeds, Violated: map[string]int{},
				FirstSeed: map[string]int64{}, Unknown: map[string]int{}}
			for s := int64(1); s <= int64(seeds); s++ {
				rep, err := Run(NewConfig(m, f, s))
				if err != nil {
					return nil, err
				}
				for _, res := range rep.Results {
					switch res.Verdict {
					case check.Fail:
						if row.Violated[res.Property] == 0 {
							row.FirstSeed[res.Property] = s
						}
						row.Violated[res.Property]++
					case check.Unknown:
						row.Unknown[res.Property]++
					}
				}
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

var matrixColumns = []struct{ property, header string }{
	{check.Linearizable, "linearizable"},
	{check.Sequential, "sequential"},
	{check.Causal, "causal"},
	{check.ReadYourWrites, "RYW"},
	{check.MonotonicReads, "MR"},
	{check.NoLostUpdates, "no-lost-upd"},
	{check.Convergence, "converges"},
}

// PrintMatrix renders rows as a table. A cell is "ok" when no seed violated
// the property, otherwise "violations/seeds (first failing seed)".
func PrintMatrix(out io.Writer, rows []MatrixRow) {
	fmt.Fprintf(out, "%-11s %-10s", "mode", "faults")
	for _, c := range matrixColumns {
		fmt.Fprintf(out, " %-13s", c.header)
	}
	fmt.Fprintln(out)
	for _, r := range rows {
		if r.Mode == CRDT {
			continue // different properties; see the crdt runs
		}
		fmt.Fprintf(out, "%-11s %-10s", r.Mode, r.Faults)
		for _, c := range matrixColumns {
			cell := "ok"
			switch {
			case c.property == check.Convergence && (r.Mode == kv.Quorum || r.Mode == kv.QuorumRR):
				cell = "n/a"
			case r.Violated[c.property] > 0:
				cell = fmt.Sprintf("%d/%d (s%d)", r.Violated[c.property], r.Seeds, r.FirstSeed[c.property])
			case r.Unknown[c.property] > 0:
				cell = fmt.Sprintf("?%d", r.Unknown[c.property])
			}
			fmt.Fprintf(out, " %-13s", cell)
		}
		fmt.Fprintln(out)
	}
}
