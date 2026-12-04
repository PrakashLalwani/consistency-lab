package sim

import (
	"fmt"
	"reflect"
	"testing"
)

type recorder struct {
	w   *World
	log *[]string
	id  NodeID
}

func (r recorder) Receive(from NodeID, msg any) {
	*r.log = append(*r.log, fmt.Sprintf("t=%d %d->%d %v", r.w.Now(), from, r.id, msg))
}

func runTrace(seed int64) []string {
	w := New(Config{Seed: seed, MinDelay: 1, MaxDelay: 50, DropRate: 0.2})
	var log []string
	for i := NodeID(0); i < 3; i++ {
		w.Add(i, recorder{w, &log, i})
	}
	for i := 0; i < 30; i++ {
		w.Send(NodeID(i%3), NodeID((i+1)%3), i)
	}
	w.RunUntil(1000)
	return log
}

func TestSameSeedSameRun(t *testing.T) {
	a, b := runTrace(7), runTrace(7)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed produced different runs")
	}
	if reflect.DeepEqual(a, runTrace(8)) {
		t.Fatal("different seeds produced identical runs; randomness is not wired in")
	}
}

func TestDelayRangeReordersMessages(t *testing.T) {
	w := New(Config{Seed: 1, MinDelay: 1, MaxDelay: 100})
	var got []int
	w.Add(1, nodeFunc(func(_ NodeID, m any) { got = append(got, m.(int)) }))
	for i := 0; i < 20; i++ {
		w.Send(0, 1, i)
	}
	w.RunUntil(1000)
	if len(got) != 20 {
		t.Fatalf("delivered %d of 20 with no drop rate", len(got))
	}
	inOrder := true
	for i := range got {
		inOrder = inOrder && got[i] == i
	}
	if inOrder {
		t.Fatal("expected some reordering between the same pair of nodes")
	}
}

func TestPartitionDropsInFlightMessagesAndHeals(t *testing.T) {
	w := New(Config{Seed: 1, MinDelay: 10, MaxDelay: 10})
	n := 0
	w.Add(1, nodeFunc(func(NodeID, any) { n++ }))
	w.Send(0, 1, "in flight")
	w.After(5, func() { w.Partition([]NodeID{0}, []NodeID{1}) })
	w.After(6, func() { w.Send(0, 1, "during") })
	w.After(20, func() { w.Heal(); w.Send(0, 1, "after") })
	w.RunUntil(100)
	if n != 1 {
		t.Fatalf("delivered %d messages, want only the one sent after heal", n)
	}
	if w.Stats.Partitioned != 2 {
		t.Fatalf("partitioned=%d, want 2", w.Stats.Partitioned)
	}
}

func TestLocalClockSkew(t *testing.T) {
	w := New(Config{Seed: 1})
	w.SetSkew(2, -150)
	w.RunUntil(1000)
	if w.LocalClock(1) != 1000 || w.LocalClock(2) != 850 {
		t.Fatalf("clocks %d %d", w.LocalClock(1), w.LocalClock(2))
	}
}

type nodeFunc func(NodeID, any)

func (f nodeFunc) Receive(from NodeID, m any) { f(from, m) }
