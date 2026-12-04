// Package history records what clients observed: every operation's
// invocation and completion, stamped with virtual time.
//
// Checkers only ever look at a History. They never peek inside replicas,
// so a verdict is about what a client could actually see.
package history

import (
	"fmt"
	"strings"
)

// Kind of operation.
type Kind uint8

const (
	Read Kind = iota
	Write
	Inc    // CRDT counter delta (Value is +1 or -1)
	Add    // CRDT set add (Value is the element)
	Remove // CRDT set remove
)

func (k Kind) String() string {
	return [...]string{"read", "write", "inc", "add", "remove"}[k]
}

// Status of an operation.
type Status uint8

const (
	Pending Status = iota
	OK
	// Timeout means the client gave up. The operation is indeterminate:
	// a write may or may not have taken effect, now or later.
	Timeout
)

// Initial is the value every register holds before any write. Writes always
// use values >= 1, and every written value is unique within a run, so a read
// result identifies exactly which write it observed.
const Initial = 0

// Op is one client operation.
type Op struct {
	ID      int
	Process int // logical process; a client gets a fresh one after a timeout
	Client  int
	Kind    Kind
	Key     string
	Value   int // value written, or value returned by a read
	Call    int64
	Return  int64 // only meaningful when Status == OK
	Status  Status
	Node    int // replica that served it, -1 if several or unknown
}

func (o Op) String() string {
	var op string
	switch o.Kind {
	case Read:
		if o.Status == OK {
			op = fmt.Sprintf("read(%s) -> %d", o.Key, o.Value)
		} else {
			op = fmt.Sprintf("read(%s)", o.Key)
		}
	default:
		op = fmt.Sprintf("%s(%s, %d)", o.Kind, o.Key, o.Value)
	}
	at := ""
	if o.Node >= 0 {
		at = fmt.Sprintf(" @r%d", o.Node)
	}
	switch o.Status {
	case OK:
		return fmt.Sprintf("p%-2d %-22s [%4dms .. %4dms]%s", o.Process, op, o.Call, o.Return, at)
	case Timeout:
		return fmt.Sprintf("p%-2d %-22s [%4dms .. ??    ] timed out%s", o.Process, op, o.Call, at)
	default:
		return fmt.Sprintf("p%-2d %-22s [%4dms .. ??    ] pending", o.Process, op, o.Call)
	}
}

// History is an append-only log of operations.
type History struct {
	Ops []Op
}

// Invoke records the start of an operation and returns its id.
func (h *History) Invoke(process, client int, kind Kind, key string, value int, now int64) int {
	id := len(h.Ops)
	h.Ops = append(h.Ops, Op{ID: id, Process: process, Client: client, Kind: kind,
		Key: key, Value: value, Call: now, Status: Pending, Node: -1})
	return id
}

// Complete records a successful return. For reads, value is the result.
func (h *History) Complete(id int, value int, node int, now int64) {
	o := &h.Ops[id]
	o.Status, o.Return, o.Node = OK, now, node
	if o.Kind == Read {
		o.Value = value
	}
}

// Fail records that the client gave up waiting.
func (h *History) Fail(id int) { h.Ops[id].Status = Timeout }

// Count returns how many operations have each status.
func (h *History) Count() (ok, timedOut, pending int) {
	for _, o := range h.Ops {
		switch o.Status {
		case OK:
			ok++
		case Timeout:
			timedOut++
		default:
			pending++
		}
	}
	return
}

// Format renders ops one per line.
func Format(ops []Op) string {
	var b strings.Builder
	for _, o := range ops {
		b.WriteString("    ")
		b.WriteString(o.String())
		b.WriteByte('\n')
	}
	return b.String()
}
