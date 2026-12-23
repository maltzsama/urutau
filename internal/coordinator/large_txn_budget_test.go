package coordinator

import (
	"testing"
	"time"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/inflight"
	pb "github.com/maltzsama/urutau/internal/transport/pb/urutau/v1"
)

// A transaction larger than a worker's share of the budget goes through: its
// partial batches give their room back as the worker commits them. Held until
// the transaction's own position was acked, they filled the share, the batch
// carrying that position was never sent, and the pipeline stopped for good
// (#929).
func TestATransactionLargerThanTheBudgetIsDelivered(t *testing.T) {
	const batches = 8
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}}, func(c *Coordinator) {
		probe := streamBatch(t, "raw.a", "0/40", true, 1)
		defer probe.Release()
		c.budget = inflight.NewBudget(1<<30, 0)
		c.budget.PerWorkerMax = 3 * wireSize(t, probe) // three of the eight fit
	})
	c.stream.Start("0/40")

	go func() {
		for i := range batches {
			pos, open := "0/40", true
			if i == batches-1 {
				pos, open = "0/50", false
			}
			b := streamBatch(t, "raw.a", pos, open, int64(i))
			b.Partial = open
			select {
			case out <- b:
			case <-t.Context().Done():
				b.Release()
				return
			}
		}
	}()

	// The worker commits what it is sent, one batch at a time.
	w := c.workers["w0"]
	for i := range batches {
		select {
		case qb := <-w.queue:
			if i < batches-1 {
				c.onAck("w0", &pb.Ack{Table: "raw.a", Position: "0/40"})
				c.onAck("w0", &pb.Ack{Table: "raw.a", BatchId: qb.id})
				below(t, c, "0/50")
			} else {
				c.onAck("w0", &pb.Ack{Table: "raw.a", Position: "0/50"})
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("batch %d of %d was never sent: %d bytes in flight", i+1, batches, c.budget.InFlight("w0"))
		}
	}
	confirms(t, c, "0/50")
}

// wireSize is what b charges to the budget, with room for the meta.
func wireSize(t *testing.T, b *dataplane.Batch) int64 {
	t.Helper()
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}}, nil)
	b.Record.Retain()
	out <- &dataplane.Batch{Table: b.Table, Record: b.Record, Mode: b.Mode, TxnOpen: b.TxnOpen}
	inFlight(t, c, "w0", 1)
	return c.index.Of("w0").Held()[0].Bytes + 16
}
