package confirmed

import (
	"testing"

	"github.com/maltzsama/urutau/dataplane"
)

// A batch that arrived after the search began says nothing of the ones that
// arrived between the two: the position it is stamped with is not confirmable.
func TestABatchFromAfterTheMarkDoesNotConfirmTheOnesBefore(t *testing.T) {
	var s Stream
	s.Start("p0")
	arrive := func(pos string) dataplane.Arrival {
		b := &dataplane.Batch{Table: "t"}
		s.Arrive(b, pos)
		return b.Arrival
	}
	before := arrive("p1")
	m := s.Mark()
	arrive("p2") // missed by the search
	after := arrive("p3")

	if got := m.Safe(after); got != "p1" {
		t.Errorf("found only a batch from after the mark: %q, want p1", got)
	}
	if got := m.Safe(before); got != "p0" {
		t.Errorf("found a batch from before the mark: %q, want p0", got)
	}
	if got := m.Safe(dataplane.Arrival{}); got != "p1" {
		t.Errorf("found none: %q, want p1", got)
	}
}
