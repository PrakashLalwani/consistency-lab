// Package kv implements a replicated key-value register store with several
// replication protocols, one per consistency model. All of them run on the
// sim package's simulated network and expose the same client interface, so
// the same workload and the same checkers can be pointed at each one.
package kv

import (
	"fmt"
	"maps"

	"github.com/PrakashLalwani/consistency-lab/history"
	"github.com/PrakashLalwani/consistency-lab/sim"
)

// Mode selects the replication protocol.
type Mode string

const (
	// Quorum: R+W>N quorum reads and writes, where reads write the value
	// they return back to a quorum before returning (ABD). Linearizable.
	Quorum Mode = "quorum"
	// QuorumRR: the same quorums, but reads return immediately and repair
	// stale replicas in the background (Dynamo-style read repair). Not
	// linearizable.
	QuorumRR Mode = "quorum-rr"
	// Sequential: writes are ordered by a sequencer and applied everywhere in
	// that order; reads are served by the client's home replica.
	Sequential Mode = "sequential"
	// Causal: vector clocks, causal delivery, and client session tokens.
	Causal Mode = "causal"
	// Eventual: any replica accepts writes, timestamped with its wall clock;
	// last writer wins.
	Eventual Mode = "eventual"
)

// RegisterModes are the modes that implement Store.
var RegisterModes = []Mode{Quorum, QuorumRR, Sequential, Causal, Eventual}

// Request is a read or a write of one key.
type Request struct {
	Kind  history.Kind
	Key   string
	Value int
}

// Response to a Request. OK=false means the client timed out.
type Response struct {
	OK    bool
	Value int // value read
	Node  int // replica that served the request, -1 if a quorum did
}

// Router picks which replica a client talks to for its next request.
type Router func() sim.NodeID

// Client issues one request at a time and reports the outcome exactly once.
type Client interface {
	sim.Node
	Do(req Request, done func(Response))
}

// Store is one replicated deployment.
type Store interface {
	Replicas() []sim.NodeID
	NewClient(id sim.NodeID, route Router) Client
	// Final is the value each key settles to once the store is quiet.
	Final() map[string]int
	// Converged reports whether every replica holds the same state.
	// applicable=false for protocols with no anti-entropy, where replicas
	// may legitimately differ forever and reads resolve the difference.
	Converged() (same, applicable bool)
}

// Options shared by all modes.
type Options struct {
	Replicas    int
	Timeout     sim.Time // client gives up after this long
	AntiEntropy sim.Time // background replication period for async modes
	// CrashRate is the probability that a quorum client crashes part-way
	// through a write, after its new version reached only one replica.
	CrashRate float64
}

// New builds a store of the given mode with replicas 0..Replicas-1.
func New(mode Mode, w *sim.World, opt Options) (Store, error) {
	switch mode {
	case Quorum, QuorumRR:
		return newQuorum(w, opt, mode == Quorum), nil
	case Sequential:
		return newSequential(w, opt), nil
	case Causal:
		return newCausal(w, opt), nil
	case Eventual:
		return newEventual(w, opt), nil
	}
	return nil, fmt.Errorf("unknown mode %q", mode)
}

func ids(n int) []sim.NodeID {
	out := make([]sim.NodeID, n)
	for i := range out {
		out[i] = sim.NodeID(i)
	}
	return out
}

func allEqual[V comparable](states []map[string]V) bool {
	for _, s := range states[1:] {
		if !maps.Equal(states[0], s) {
			return false
		}
	}
	return true
}

// client holds the bookkeeping every protocol's client needs: one
// outstanding operation, a timeout, and ignoring replies to abandoned ops.
type client struct {
	w       *sim.World
	id      sim.NodeID
	timeout sim.Time
	seq     uint64
	cur     uint64
	done    func(Response)
}

func (c *client) begin(done func(Response)) uint64 {
	c.seq++
	op := c.seq
	c.cur, c.done = op, done
	c.w.After(c.timeout, func() {
		if c.cur == op {
			c.finish(Response{Node: -1})
		}
	})
	return op
}

func (c *client) active(op uint64) bool { return op != 0 && op == c.cur }

func (c *client) finish(r Response) {
	d := c.done
	c.cur, c.done = 0, nil
	d(r)
}
