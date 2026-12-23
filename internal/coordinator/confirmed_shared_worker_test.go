package coordinator

import (
	"testing"

	"github.com/maltzsama/urutau/internal/inflight"
	pb "github.com/maltzsama/urutau/internal/transport/pb/urutau/v1"
	"github.com/maltzsama/urutau/position"
)

// One worker owns two tables. The later table committing first must not
// confirm past the earlier table's batch, which is still in flight: the
// Postgres slot would free WAL that batch needs after a crash.
func TestConfirmedPositionHoldsForTheWorkersOtherTable(t *testing.T) {
	c, _ := coordHarness()
	idx := inflight.NewPositionIndex("run-1")
	c.index.Set("w0", idx)
	c.confirmed.Baseline("w0", position.MustLSN("0/10"))
	idx.Add(inflight.Batch{ID: 1, Table: "raw.a", High: position.MustLSN("0/50")})
	c.sent.Note("raw.a", "0/50")
	idx.Add(inflight.Batch{ID: 2, Table: "raw.b", High: position.MustLSN("0/60")})
	c.sent.Note("raw.b", "0/60")

	c.onAck("w0", &pb.Ack{Table: "raw.b", Position: "0/60"})

	if !idx.Holds(1) {
		t.Fatal("raw.a's batch must still be in flight")
	}
	got := c.confirmedPosition()
	if got != nil && got.Compare(position.MustLSN("0/50")) >= 0 {
		t.Fatalf("confirmed = %v with raw.a's batch at 0/50 uncommitted", got)
	}
}
