package postgres

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/position"
	"github.com/maltzsama/urutau/source"
)

// aliveReader holds one row of an open transaction and counts the status
// updates it sends, one due every 5 ms.
func aliveReader(t *testing.T, out chan *dataplane.Batch, sent *atomic.Int64, fail error) *Reader {
	t.Helper()
	st := orderState()
	r := directReader(out, st, source.TableRef{Source: "shop.a", Target: "raw.a", PrimaryKey: []string{"id"}}, true)
	r.aliveEvery = 5 * time.Millisecond
	r.sendStatus = func(context.Context, position.LSN) error { sent.Add(1); return fail }
	if err := r.appendChange(r.relByID[1], rowchange.OpInsert, rowPos(st, map[string]any{"id": int64(1)}), nil); err != nil {
		t.Fatal(err)
	}
	return r
}

// A full pipeline blocks the reader for as long as the sink needs. Silent all
// that time, it was dropped by the server for wal_sender_timeout, and the
// transaction started over.
func TestReaderKeepsReportingWhileThePipelineIsFull(t *testing.T) {
	out := make(chan *dataplane.Batch) // nobody reads yet
	var sent atomic.Int64
	r := aliveReader(t, out, &sent, nil)
	done := make(chan error, 1)
	go func() { done <- r.closeTxn(context.Background(), *position.MustLSN("0/20")) }()

	for deadline := time.Now().Add(5 * time.Second); sent.Load() < 3; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d status updates while blocked, want them to keep coming", sent.Load())
		}
	}
	(<-out).Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A connection that breaks while the reader is blocked ends the attempt: the
// reconnect replays the transaction.
func TestReaderStopsWaitingWhenTheConnectionBreaks(t *testing.T) {
	broken := errors.New("broken")
	var sent atomic.Int64
	r := aliveReader(t, make(chan *dataplane.Batch), &sent, broken)
	if err := r.closeTxn(t.Context(), *position.MustLSN("0/20")); !errors.Is(err, broken) {
		t.Fatalf("closeTxn = %v, want the connection's error", err)
	}
}

// Decoding a long transaction, the reader is never idle: the update must not
// wait for a quiet receive.
func TestReaderReportsBetweenMessages(t *testing.T) {
	var sent atomic.Int64
	r := aliveReader(t, make(chan *dataplane.Batch, 1), &sent, nil)
	r.aliveEvery = time.Hour
	r.lastStatus = time.Now()
	if err := r.stayAlive(t.Context()); err != nil || sent.Load() != 0 {
		t.Fatalf("%d updates right after one (err %v), want none", sent.Load(), err)
	}
	r.lastStatus = time.Now().Add(-2 * time.Hour)
	if err := r.stayAlive(t.Context()); err != nil || sent.Load() != 1 {
		t.Fatalf("%d updates once due (err %v), want 1", sent.Load(), err)
	}
	r.releasePending()
}
