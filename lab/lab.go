// Package lab runs experiments: a seeded workload against one replication
// mode under a chosen set of faults, followed by every checker.
package lab

import (
	"fmt"
	"slices"
	"strings"

	"github.com/PrakashLalwani/consistency-lab/check"
	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/kv"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// CRDT is the mode name for the CRDT experiment (counters and sets rather
// than registers).
const CRDT kv.Mode = "crdt"

// Modes lists every mode the lab can run.
var Modes = append(slices.Clone(kv.RegisterModes), CRDT)

// Timeline of an experiment, in virtual milliseconds.
const (
	PartitionStart sim.Time = 150
	PartitionEnd   sim.Time = 450
	Timeout        sim.Time = 150
	AntiEntropy    sim.Time = 40
	MaxSkew        sim.Time = 200
	settle         sim.Time = 1000 // quiet time after the workload for replicas to converge
)

// Faults to inject.
type Faults struct {
	Partition bool // isolate replica r0 and client c0 from everyone else
	Skew      bool // offset each replica's wall clock by up to ±MaxSkew
	Lossy     bool // 5% message loss and 1-60ms latency (heavy reordering)
	Crash     bool // 30% of quorum writes: the coordinating client crashes mid-write
}

// ParseFaults reads "none" or a comma-separated list such as "partition,skew".
func ParseFaults(s string) (Faults, error) {
	var f Faults
	for _, p := range strings.Split(s, ",") {
		switch strings.TrimSpace(p) {
		case "", "none":
		case "partition":
			f.Partition = true
		case "skew":
			f.Skew = true
		case "lossy":
			f.Lossy = true
		case "crash":
			f.Crash = true
		case "all":
			f = Faults{true, true, true, true}
		default:
			return f, fmt.Errorf("unknown fault %q (want none, partition, skew, lossy, crash, all)", p)
		}
	}
	return f, nil
}

func (f Faults) String() string {
	var out []string
	if f.Partition {
		out = append(out, "partition")
	}
	if f.Skew {
		out = append(out, "skew")
	}
	if f.Lossy {
		out = append(out, "lossy")
	}
	if f.Crash {
		out = append(out, "crash")
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ",")
}

// Config of one run.
type Config struct {
	Mode     kv.Mode
	Faults   Faults
	Seed     int64
	Replicas int
	Clients  int
	Ops      int // operations per client
}

// NewConfig returns the default experiment size: 3 replicas, 3 clients,
// 20 operations each, over two keys.
func NewConfig(mode kv.Mode, f Faults, seed int64) Config {
	return Config{Mode: mode, Faults: f, Seed: seed, Replicas: 3, Clients: 3, Ops: 20}
}

// Report is everything a run produced.
type Report struct {
	Config  Config
	History *history.History
	Results []check.Result
	Final   map[string]int
	Net     sim.Stats
	Skews   []sim.Time
}

// Result returns the verdict for one property.
func (r *Report) Result(property string) check.Result {
	for _, res := range r.Results {
		if res.Property == property {
			return res
		}
	}
	return check.Result{Property: property, Verdict: check.NotApplicable}
}

// Availability counts completed vs invoked ops for client c0 (the minority
// side of the partition) and for every other client, restricted to ops
// invoked while the partition was in place (or all ops if there was none).
func (r *Report) Availability() (minorityOK, minority, majorityOK, majority int) {
	for _, o := range r.History.Ops {
		if r.Config.Faults.Partition && (o.Call < PartitionStart || o.Call >= PartitionEnd) {
			continue
		}
		ok := 0
		if o.Status == history.OK {
			ok = 1
		}
		if o.Client == 0 {
			minorityOK, minority = minorityOK+ok, minority+1
		} else {
			majorityOK, majority = majorityOK+ok, majority+1
		}
	}
	return
}

// Latencies of completed operations of one kind (reads, or everything
// else), sorted.
func (r *Report) Latencies(reads bool) []sim.Time {
	var out []sim.Time
	for _, o := range r.History.Ops {
		if o.Status == history.OK && (o.Kind == history.Read) == reads {
			out = append(out, o.Return-o.Call)
		}
	}
	slices.Sort(out)
	return out
}

func clientID(i int) sim.NodeID { return sim.NodeID(100 + i) }

// Run executes one experiment. The same Config always gives the same Report.
func Run(cfg Config) (*Report, error) {
	netCfg := sim.Config{Seed: cfg.Seed, MinDelay: 1, MaxDelay: 10}
	if cfg.Faults.Lossy {
		netCfg.MaxDelay, netCfg.DropRate = 60, 0.05
	}
	w := sim.New(netCfg)
	rep := &Report{Config: cfg, History: &history.History{}}
	opt := kv.Options{Replicas: cfg.Replicas, Timeout: Timeout, AntiEntropy: AntiEntropy}
	if cfg.Faults.Crash {
		opt.CrashRate = 0.3
	}

	var (
		replicas  []sim.NodeID
		newClient func(id sim.NodeID, route kv.Router) kv.Client
		finish    func()
	)
	if cfg.Mode == CRDT {
		cs := newCRDTStore(w, opt)
		replicas, newClient = cs.ids(), cs.newClient
		finish = func() { cs.verdicts(rep) }
	} else {
		store, err := kv.New(cfg.Mode, w, opt)
		if err != nil {
			return nil, err
		}
		replicas, newClient = store.Replicas(), store.NewClient
		finish = func() { registerVerdicts(rep, store) }
	}

	for _, r := range replicas {
		var skew sim.Time
		if cfg.Faults.Skew {
			skew = w.Rand().Int63n(2*MaxSkew+1) - MaxSkew
			w.SetSkew(r, skew)
		}
		rep.Skews = append(rep.Skews, skew)
	}
	if cfg.Faults.Partition {
		minority := []sim.NodeID{replicas[0], clientID(0)}
		var majority []sim.NodeID
		majority = append(majority, replicas[1:]...)
		for i := 1; i < cfg.Clients; i++ {
			majority = append(majority, clientID(i))
		}
		w.After(PartitionStart, func() { w.Partition(minority, majority) })
		w.After(PartitionEnd, w.Heal)
	}

	running, nextValue, nextProcess := cfg.Clients, 0, cfg.Clients
	for i := 0; i < cfg.Clients; i++ {
		id := clientID(i)
		home := replicas[i%len(replicas)]
		route := func() sim.NodeID { // a load balancer that only picks reachable replicas
			var up []sim.NodeID
			for _, r := range replicas {
				if w.Reachable(id, r) {
					up = append(up, r)
				}
			}
			if cfg.Mode == kv.Sequential || len(up) == 0 {
				return home
			}
			return up[w.Rand().Intn(len(up))]
		}
		c := newClient(id, route)
		w.Add(id, c)
		d := &driver{w: w, h: rep.History, c: c, client: i, process: i, left: cfg.Ops, crdt: cfg.Mode == CRDT,
			nextValue: &nextValue, nextProcess: &nextProcess, done: func() { running-- }}
		d.next()
	}
	w.RunWhile(func() bool { return running > 0 }, 60_000)
	w.RunUntil(max(w.Now(), PartitionEnd) + settle)
	rep.Net = w.Stats
	finish()
	return rep, nil
}

func registerVerdicts(rep *Report, store kv.Store) {
	h := rep.History
	rep.Final = store.Final()
	conv := check.Result{Property: check.Convergence, Verdict: check.Pass}
	switch same, applicable := store.Converged(); {
	case !applicable:
		conv.Verdict, conv.Detail = check.NotApplicable, "no anti-entropy; quorum reads resolve divergent replicas"
	case !same:
		conv.Verdict, conv.Detail = check.Fail, "replicas still differ after the network healed and went quiet"
	}
	rep.Results = []check.Result{
		check.CheckLinearizable(h),
		check.CheckSequential(h),
		check.CheckCausal(h),
		check.CheckReadYourWrites(h),
		check.CheckMonotonicReads(h),
		check.CheckNoLostUpdates(h, rep.Final),
		conv,
	}
}

// driver is one client's closed-loop workload: think, issue an op, wait for
// the result or a timeout, repeat. After a timeout the client continues as a
// new logical process, because the outcome of the abandoned op is unknown.
type driver struct {
	w           *sim.World
	h           *history.History
	c           kv.Client
	client      int
	process     int
	left        int
	crdt        bool
	nextValue   *int
	nextProcess *int
	done        func()
}

var keys = []string{"x", "y"}

func (d *driver) next() {
	if d.left == 0 {
		d.done()
		return
	}
	d.left--
	d.w.After(1+d.w.Rand().Int63n(20), func() {
		req := d.request()
		id := d.h.Invoke(d.process, d.client, req.Kind, req.Key, req.Value, d.w.Now())
		d.c.Do(req, func(res kv.Response) {
			if res.OK {
				d.h.Complete(id, res.Value, res.Node, d.w.Now())
			} else {
				d.h.Fail(id)
				d.process = *d.nextProcess
				*d.nextProcess++
			}
			d.next()
		})
	})
}

func (d *driver) request() kv.Request {
	rng := d.w.Rand()
	if d.crdt {
		switch n := rng.Intn(10); {
		case n < 5:
			delta := 1
			if rng.Intn(10) < 3 {
				delta = -1
			}
			return kv.Request{Kind: history.Inc, Key: "hits", Value: delta}
		case n < 8:
			return kv.Request{Kind: history.Add, Key: "cart", Value: 1 + rng.Intn(8)}
		default: // only elements 1-4 are ever removed
			return kv.Request{Kind: history.Remove, Key: "cart", Value: 1 + rng.Intn(4)}
		}
	}
	key := keys[rng.Intn(len(keys))]
	if rng.Intn(2) == 0 {
		return kv.Request{Kind: history.Read, Key: key}
	}
	*d.nextValue++
	return kv.Request{Kind: history.Write, Key: key, Value: *d.nextValue}
}
