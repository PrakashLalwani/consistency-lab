// Package sim is a deterministic, single-threaded network simulator.
//
// Everything that is normally non-deterministic in a distributed system
// (message latency, reordering, loss, partitions, clock skew) is driven by one
// seeded random source and one virtual clock. Events run one at a time in
// (time, sequence) order, so the same seed always produces the same run.
// No goroutines, no sockets, no sleeps.
package sim

import (
	"container/heap"
	"math/rand"
)

// Time is virtual time in milliseconds since the start of the run.
type Time = int64

// NodeID identifies a replica or a client in the simulated network.
type NodeID int

// Node is anything that can receive messages.
type Node interface {
	Receive(from NodeID, msg any)
}

// Config describes the network. Latency for each message is drawn uniformly
// from [MinDelay, MaxDelay]; a wide range reorders messages between the same
// pair of nodes. DropRate is the independent probability that a message is lost.
type Config struct {
	Seed     int64
	MinDelay Time
	MaxDelay Time
	DropRate float64
}

// Stats counts what happened to messages.
type Stats struct {
	Sent, Delivered, Dropped, Partitioned int
}

// World owns the virtual clock, the event queue and the network.
type World struct {
	cfg   Config
	rng   *rand.Rand
	now   Time
	seq   uint64
	queue eventQueue
	nodes map[NodeID]Node
	side  map[NodeID]int // partition side; absent = connected to every side
	skew  map[NodeID]Time
	Stats Stats
}

// New creates a world. Identical configs produce identical runs.
func New(cfg Config) *World {
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	return &World{
		cfg:   cfg,
		rng:   rand.New(rand.NewSource(cfg.Seed)),
		nodes: map[NodeID]Node{},
		side:  map[NodeID]int{},
		skew:  map[NodeID]Time{},
	}
}

// Add registers a node under an id.
func (w *World) Add(id NodeID, n Node) { w.nodes[id] = n }

// Now is the true (global) virtual time. Nodes must not use it as their clock;
// they should call LocalClock, which includes skew.
func (w *World) Now() Time { return w.now }

// Rand is the run's only source of randomness.
func (w *World) Rand() *rand.Rand { return w.rng }

// SetSkew offsets a node's local clock from true time.
func (w *World) SetSkew(id NodeID, offset Time) { w.skew[id] = offset }

// LocalClock is what a wall clock on node id would read right now.
func (w *World) LocalClock(id NodeID) Time { return w.now + w.skew[id] }

// Partition splits the network into sides. Messages between nodes on
// different sides are lost, including messages already in flight. Nodes not
// listed stay connected to every side.
func (w *World) Partition(sides ...[]NodeID) {
	w.side = map[NodeID]int{}
	for i, s := range sides {
		for _, id := range s {
			w.side[id] = i + 1
		}
	}
}

// Heal removes all partitions.
func (w *World) Heal() { w.side = map[NodeID]int{} }

// Reachable reports whether a message from a to b would currently get through
// the partition (it may still be dropped by DropRate).
func (w *World) Reachable(a, b NodeID) bool {
	sa, okA := w.side[a]
	sb, okB := w.side[b]
	return !okA || !okB || sa == sb
}

// Send transmits msg from one node to another with a random delay.
func (w *World) Send(from, to NodeID, msg any) {
	w.Stats.Sent++
	if !w.Reachable(from, to) {
		w.Stats.Partitioned++
		return
	}
	if w.cfg.DropRate > 0 && w.rng.Float64() < w.cfg.DropRate {
		w.Stats.Dropped++
		return
	}
	delay := w.cfg.MinDelay
	if span := w.cfg.MaxDelay - w.cfg.MinDelay; span > 0 {
		delay += w.rng.Int63n(span + 1)
	}
	w.After(delay, func() {
		if !w.Reachable(from, to) { // partition started while in flight
			w.Stats.Partitioned++
			return
		}
		if n, ok := w.nodes[to]; ok {
			w.Stats.Delivered++
			n.Receive(from, msg)
		}
	})
}

// After schedules fn to run d milliseconds from now.
func (w *World) After(d Time, fn func()) {
	w.seq++
	heap.Push(&w.queue, event{at: w.now + d, seq: w.seq, fn: fn})
}

// Every runs fn every period milliseconds, forever. Use RunUntil to bound it.
func (w *World) Every(period Time, fn func()) {
	var tick func()
	tick = func() { fn(); w.After(period, tick) }
	w.After(period, tick)
}

// RunUntil processes events in order until the queue is empty or the next
// event is after deadline. The clock ends at deadline.
func (w *World) RunUntil(deadline Time) {
	for w.queue.Len() > 0 && w.queue[0].at <= deadline {
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		e.fn()
	}
	if w.now < deadline {
		w.now = deadline
	}
}

// RunWhile processes events while cond holds, stopping at deadline at the latest.
func (w *World) RunWhile(cond func() bool, deadline Time) {
	for cond() && w.queue.Len() > 0 && w.queue[0].at <= deadline {
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		e.fn()
	}
}

type event struct {
	at  Time
	seq uint64 // tie-break: FIFO for events scheduled at the same instant
	fn  func()
}

type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}
