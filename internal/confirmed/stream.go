package confirmed

import (
	"slices"
	"sync"

	"github.com/maltzsama/urutau/dataplane"
)

// Stream numbers the source's batches in the order they arrive and keeps the
// ones not handed on yet: in the snapshot gate, the re-slice pause, the staged
// accumulator, or a send that waits for room. Those are in no worker's
// in-flight window, and later batches can overtake them.
//
// Each batch is stamped with the position of the last transaction that had
// wholly arrived before it. The oldest batch not durable yet, wherever it is,
// holds the confirmed position there. Arrival order alone decides which one is
// the oldest, so no two positions are compared. The zero value is ready to
// use.
type Stream struct {
	mu   sync.Mutex
	next uint64
	// closed is the position of the last transaction that wholly arrived.
	closed  string
	pending map[string][]dataplane.Arrival
}

// Start sets the position the stream resumes from.
func (s *Stream) Start(pos string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = pos
}

// Arrive stamps b, whose last row is at pos, and keeps it until HandedOn.
func (s *Stream) Arrive(b *dataplane.Batch, pos string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	b.Arrival = dataplane.Arrival{First: s.next, Last: s.next, Safe: s.closed}
	if s.pending == nil {
		s.pending = map[string][]dataplane.Arrival{}
	}
	s.pending[b.Table] = append(s.pending[b.Table], b.Arrival)
	if !b.TxnOpen && pos != "" {
		s.closed = pos
	}
}

// Mark is the stream at one moment: the last batch that had arrived, and the
// position of the last transaction that had wholly arrived.
type Mark struct {
	last   uint64
	closed string
}

// Mark returns where the stream is now. A search for the oldest batch not
// durable takes it first (see Safe).
func (s *Stream) Mark() Mark {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Mark{last: s.next, closed: s.closed}
}

// Safe returns the position confirmable when oldest is the oldest batch a
// search begun at m found not durable, zero for none. The search looks in one
// place after another while batches keep arriving, so it can miss one that
// arrived after m and find a later one, stamped with the position of the one
// it missed. A batch from after m therefore only says that every batch up to m
// is durable.
func (m Mark) Safe(oldest dataplane.Arrival) string {
	if oldest.First == 0 || oldest.First > m.last {
		return m.closed
	}
	return oldest.Safe
}

// HandedOn drops the batches of table that a, a sent batch, holds: every one
// of them is now in the workers' in-flight windows.
func (s *Stream) HandedOn(table string, a dataplane.Arrival) {
	if a.First == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending[table] = slices.DeleteFunc(s.pending[table], func(p dataplane.Arrival) bool {
		return p.First >= a.First && p.First <= a.Last
	})
}

// Oldest returns the oldest batch not handed on, zero when there is none.
func (s *Stream) Oldest() dataplane.Arrival {
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldest dataplane.Arrival
	for _, q := range s.pending {
		for _, a := range q {
			oldest = Older(oldest, a)
		}
	}
	return oldest
}

// Older returns whichever of a and b arrived first; a zero Arrival stands for
// none.
func Older(a, b dataplane.Arrival) dataplane.Arrival {
	if a.First == 0 || (b.First != 0 && b.First < a.First) {
		return b
	}
	return a
}
