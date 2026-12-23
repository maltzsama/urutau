package coordinator

import (
	"context"
	"testing"
	"time"

	"github.com/maltzsama/urutau/core"
	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/inflight"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/internal/staged"
	"github.com/maltzsama/urutau/internal/transport"
	pb "github.com/maltzsama/urutau/internal/transport/pb/urutau/v1"
	"github.com/maltzsama/urutau/position"
	"github.com/maltzsama/urutau/source"
)

// streamHarness is coordHarness with the pump running, so batches reach the
// workers the way the reader's do. owners maps each table to its workers.
func streamHarness(t *testing.T, owners map[string][]string, setup func(*Coordinator)) (*Coordinator, chan<- *dataplane.Batch) {
	t.Helper()
	c, _ := coordHarness()
	c.workers = map[string]*workerState{}
	routes := map[string][]*workerState{}
	for table, names := range owners {
		ref := source.TableRef{Source: "shop." + table, Target: table, PrimaryKey: []string{"id"}}
		c.refs = append(c.refs, ref)
		for _, name := range names {
			w := c.workers[name]
			if w == nil {
				w = &workerState{name: name, attached: true, queue: make(chan queuedBatch, 64)}
				c.workers[name] = w
				c.index.Set(name, inflight.NewPositionIndex("run-1"))
			}
			w.refs = append(w.refs, ref)
			routes[table] = append(routes[table], w)
		}
	}
	c.publishRouting(newRouting(routes, map[string][]source.Chunk{}))
	if setup != nil {
		setup(c)
	}
	out := make(chan *dataplane.Batch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.pump(ctx, out) }()
	t.Cleanup(func() { cancel(); <-done })
	return c, out
}

// streamBatch is a source batch of table: one row per id, all at pos.
// open: more batches of its transaction follow.
func streamBatch(t *testing.T, table, pos string, open bool, ids ...int64) *dataplane.Batch {
	t.Helper()
	changes := make([]rowchange.Change, len(ids))
	for i, id := range ids {
		changes[i] = rowchange.Change{
			Op: rowchange.OpInsert, Table: table, Key: []any{id},
			After: map[string]any{"id": id}, Position: pos, IngestTS: time.Now(),
		}
	}
	rec, err := transport.RecordFromChanges(changes, transport.InferSchemaFromChanges(changes), nil)
	if err != nil {
		t.Fatal(err)
	}
	return &dataplane.Batch{Table: table, Record: rec, Mode: dataplane.UpsertMode, TxnOpen: open}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func inFlight(t *testing.T, c *Coordinator, worker string, n int) {
	t.Helper()
	eventually(t, worker+" in flight", func() bool { return c.index.InFlight(worker) == n })
}

// settle returns once the pump has finished with every batch fed before: the
// feed channel is unbuffered, and a batch of a paused table is only held.
func settle(t *testing.T, c *Coordinator, out chan<- *dataplane.Batch) {
	t.Helper()
	c.pauseTable("raw.nobody")
	select {
	case out <- &dataplane.Batch{Table: "raw.nobody"}:
	case <-time.After(2 * time.Second):
		t.Fatal("the pump is stuck")
	}
}

// ack plays worker's commit, its Flight stream having taken what was queued.
func ack(c *Coordinator, worker, table, pos string) {
	for q := c.workers[worker].queue; len(q) > 0; {
		<-q
	}
	c.onAck(worker, &pb.Ack{Table: table, Position: pos})
}

// below fails unless the confirmed position is short of pos.
func below(t *testing.T, c *Coordinator, pos string) {
	t.Helper()
	if got := c.confirmedPosition(); got != nil && got.Compare(position.MustLSN(pos)) >= 0 {
		t.Fatalf("confirmed = %v with data at %s uncommitted", got, pos)
	}
}

func confirms(t *testing.T, c *Coordinator, pos string) {
	t.Helper()
	eventually(t, "confirmed "+pos, func() bool {
		got := c.confirmedPosition()
		return got != nil && got.String() == pos
	})
}

// A transaction's first table is committed before its second one is even
// read: the transaction's position is not confirmable yet (#926).
func TestConfirmedPositionWaitsForTheWholeTransaction(t *testing.T) {
	for name, b := range map[string]string{"one worker": "w0", "two workers": "w1"} {
		t.Run(name, func(t *testing.T) {
			c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}, "raw.b": {b}}, nil)
			out <- streamBatch(t, "raw.a", "0/50", true, 1)
			inFlight(t, c, "w0", 1)
			ack(c, "w0", "raw.a", "0/50")
			below(t, c, "0/50")

			out <- streamBatch(t, "raw.b", "0/50", false, 1)
			inFlight(t, c, b, 1)
			below(t, c, "0/50")
			ack(c, b, "raw.b", "0/50")
			confirms(t, c, "0/50")
		})
	}
}

// One partition's share is committed while another's still waits to be sent.
func TestConfirmedPositionHoldsForAnUnsentShare(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0", "w1"}}, func(c *Coordinator) {
		c.workers["w1"].queue = make(chan queuedBatch)
	})
	names := []string{"w0", "w1"}
	out <- streamBatch(t, "raw.a", "0/50", false, ownerKey(t, names, 0), ownerKey(t, names, 1))
	eventually(t, "w0's share queued", func() bool { return len(c.workers["w0"].queue) == 1 })
	ack(c, "w0", "raw.a", "0/50")
	below(t, c, "0/50")

	<-c.workers["w1"].queue
	settle(t, c, out)
	ack(c, "w1", "raw.a", "0/50")
	confirms(t, c, "0/50")
}

// A table's batch held back, in the snapshot gate or the re-slice pause, is
// older than what the same worker then commits for another table.
func TestConfirmedPositionHoldsForAHeldBatch(t *testing.T) {
	hold := map[string]struct {
		hold, release func(*Coordinator)
	}{
		"snapshot gate": {
			func(c *Coordinator) { c.openWindow("raw.a", 0) },
			func(c *Coordinator) { _ = c.closeWindow(context.Background(), "raw.a", 0) },
		},
		"re-slice pause": {
			func(c *Coordinator) { c.pauseTable("raw.a") },
			func(c *Coordinator) { c.resumeTable("raw.a") },
		},
	}
	for name, h := range hold {
		t.Run(name, func(t *testing.T) {
			c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}, "raw.b": {"w0"}}, h.hold)
			out <- streamBatch(t, "raw.a", "0/50", false, 1)
			out <- streamBatch(t, "raw.b", "0/60", false, 1)
			inFlight(t, c, "w0", 1)
			ack(c, "w0", "raw.b", "0/60")
			below(t, c, "0/50")

			h.release(c)
			inFlight(t, c, "w0", 1)
			below(t, c, "0/50")
			ack(c, "w0", "raw.a", "0/50")
			confirms(t, c, "0/60")
		})
	}
}

// On a staged table the owners' acks empty their windows before the cycle is
// committed.
func TestConfirmedPositionHoldsUntilTheStagedCycleCommits(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0", "w1"}}, func(c *Coordinator) {
		c.snk = fakeStagedSink{}
		c.runCtx = context.Background()
	})
	names := []string{"w0", "w1"}
	out <- streamBatch(t, "raw.a", "0/50", false, ownerKey(t, names, 0), ownerKey(t, names, 1))
	settle(t, c, out)
	ack(c, "w0", "raw.a", "0/50")
	ack(c, "w1", "raw.a", "0/50")
	below(t, c, "0/50")

	seqs := c.staged.OpenSeqs(core.TableRef{Target: "raw.a"})
	if len(seqs) != 1 {
		t.Fatalf("open cycles = %v, want one", seqs)
	}
	for _, w := range names {
		c.onStagedBatch(w, &pb.StagedBatch{Table: "raw.a", Seq: seqs[0], Descriptor_: []byte{1}, Position: "0/50"})
	}
	confirms(t, c, "0/50")
}

// A staged cycle's position says nothing about the other tables its owner
// holds (#927).
func TestStagedCommitDoesNotPassTheOwnersOtherTable(t *testing.T) {
	c, _ := coordHarness()
	c.runCtx = context.Background()
	c.snk = fakeStagedSink{}
	c.confirmed.Baseline("w0", position.MustLSN("0/10"))
	c.index.Of("w0").Add(inflight.Batch{ID: 1, Table: "raw.b", High: position.MustLSN("0/50")})
	c.sent.Note("raw.b", "0/50")
	c.sent.Note("raw.a", "0/60")

	err := c.commitStagedCycle(&staged.Cycle{
		Ref: core.TableRef{Target: "raw.a"}, Seq: 2, BatchPos: "0/60",
		Owners: map[string]bool{"w0": true}, Descriptors: [][]byte{{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	below(t, c, "0/50")
}

// With a transaction always in flight the confirmed position still follows
// the committed ones, and a table gone idle does not hold it.
func TestConfirmedPositionFollowsABusyWorker(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}, "raw.b": {"w0"}, "raw.idle": {"w0"}}, nil)
	out <- streamBatch(t, "raw.idle", "0/10", false, 1)
	inFlight(t, c, "w0", 1)
	ack(c, "w0", "raw.idle", "0/10")

	txn := func(pos string) {
		out <- streamBatch(t, "raw.a", pos, true, 1)
		out <- streamBatch(t, "raw.b", pos, false, 1)
		settle(t, c, out)
	}
	txn("0/20")
	prev := "0/20"
	for _, next := range []string{"0/30", "0/40", "0/50"} {
		txn(next)
		ack(c, "w0", "raw.a", prev)
		ack(c, "w0", "raw.b", prev)
		confirms(t, c, prev)
		prev = next
	}
}

// While the first transaction after a resume is in flight the confirmed
// position stays at the resume point.
func TestConfirmedPositionStaysAtTheResumePointWhileOwed(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}}, func(c *Coordinator) {
		c.confirmed.Baseline("w0", position.MustLSN("0/10"))
		c.stream.Start("0/10")
	})
	out <- streamBatch(t, "raw.a", "0/50", false, 1)
	inFlight(t, c, "w0", 1)
	confirms(t, c, "0/10")
	ack(c, "w0", "raw.a", "0/50")
	confirms(t, c, "0/50")
}

// The oldest batch owed is the one that arrived first, so positions with no
// order between them (opaque offsets) need no comparison.
func TestConfirmedPositionTakesTheOldestByArrival(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}, "raw.b": {"w1"}}, func(c *Coordinator) {
		c.src = opaqueSource{}
		c.stream.Start("cookie-0")
	})
	out <- streamBatch(t, "raw.a", "cookie-1", false, 1)
	out <- streamBatch(t, "raw.b", "cookie-2", false, 1)
	inFlight(t, c, "w0", 1)
	inFlight(t, c, "w1", 1)
	confirms(t, c, "cookie-0")
	ack(c, "w0", "raw.a", "cookie-1")
	confirms(t, c, "cookie-1")
}

// A worker retired or rolled back no longer holds the confirmed position, even
// with its index left behind.
func TestARemovedWorkerDoesNotHoldTheConfirmedPosition(t *testing.T) {
	c, _ := coordHarness()
	// Another worker stays registered.
	c.confirmed.Baseline("w1", position.MustLSN("0/10"))
	c.stream.Start("0/10")
	b := &dataplane.Batch{Table: "raw.orders"}
	c.stream.Arrive(b, "0/50")
	c.index.Of("w0").Add(inflight.Batch{ID: 1, Table: "raw.orders", Arrival: b.Arrival})
	c.stream.HandedOn("raw.orders", b.Arrival)
	c.sent.Note("raw.orders", "0/50")
	confirms(t, c, "0/10")
	c.mu.Lock()
	delete(c.workers, "w0")
	c.mu.Unlock()
	confirms(t, c, "0/50")
}
