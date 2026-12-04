// Command lab runs one consistency experiment, or a matrix of them.
//
//	go run ./cmd/lab -mode=quorum -faults=partition -seed=42
//	go run ./cmd/lab -mode=eventual -faults=skew -seed=3 -v
//	go run ./cmd/lab -matrix -seeds=20
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/PrakashLalwani/consistency-lab/kv"
	"github.com/PrakashLalwani/consistency-lab/lab"
)

func main() {
	var names []string
	for _, m := range lab.Modes {
		names = append(names, string(m))
	}
	mode := flag.String("mode", "quorum", "replication mode: "+strings.Join(names, ", "))
	faults := flag.String("faults", "none", "comma-separated faults: none, partition, skew, lossy, crash, all")
	seed := flag.Int64("seed", 1, "seed for the simulated network and workload")
	clients := flag.Int("clients", 3, "number of clients")
	ops := flag.Int("ops", 20, "operations per client")
	verbose := flag.Bool("v", false, "print the full history")
	matrix := flag.Bool("matrix", false, "run every mode under every single fault for seeds 1..-seeds")
	seeds := flag.Int("seeds", 50, "number of seeds for -matrix")
	flag.Parse()

	if *matrix {
		fs := []lab.Faults{{}, {Partition: true}, {Skew: true}, {Lossy: true}, {Crash: true}}
		rows, err := lab.Matrix(kv.RegisterModes, fs, *seeds)
		if err != nil {
			fail(err)
		}
		fmt.Printf("seeds 1..%d per row; a cell is ok, or violations/seeds (first failing seed)\n\n", *seeds)
		lab.PrintMatrix(os.Stdout, rows)
		return
	}

	f, err := lab.ParseFaults(*faults)
	if err != nil {
		fail(err)
	}
	cfg := lab.NewConfig(kv.Mode(*mode), f, *seed)
	cfg.Clients, cfg.Ops = *clients, *ops
	rep, err := lab.Run(cfg)
	if err != nil {
		fail(err)
	}
	rep.Print(os.Stdout, *verbose)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "lab:", err)
	os.Exit(2)
}
