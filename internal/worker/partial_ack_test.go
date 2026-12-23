package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
)

// partialIngest is a partial batch of one insert, sent as batch seq.
func partialIngest(t *testing.T, id int64, seq uint64, staged bool) Ingest {
	t.Helper()
	ing := toIngest(t, chg("raw.orders", rowchange.OpInsert, id, "a", "0/1"))
	ing.Batch.Seq, ing.Batch.Partial, ing.Batch.Staged = seq, true, staged
	return ing
}

// A partial batch is acked by its id, after the commit that holds its rows
// and never before it (#929).
func TestAPartialBatchIsAckedByIDAfterItsCommit(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%v", staged), func(t *testing.T) {
			var events []string // written by the committer alone
			w := New(Config{MaxRows: 100, MaxInterval: time.Hour})
			if staged {
				w.Register("raw.orders", &stagingCommitter{desc: []byte("d")}, dataplane.UpsertMode)
				w.SetKnownSchema("raw.orders", testSchema())
				w.OnStaged(func(_ string, seq uint64, _ []byte, _, _ string, _ []uint32, _ bool) error {
					events = append(events, fmt.Sprintf("commit %d", seq))
					return nil
				})
				if err := w.SetStaged("raw.orders"); err != nil {
					t.Fatal(err)
				}
			} else {
				regTable(t, w, "raw.orders", CommitterFunc(func(context.Context, *dataplane.Batch) error {
					events = append(events, "commit")
					return nil
				}), dataplane.UpsertMode)
			}
			w.OnMarkerCommitted(func(_ string, id uint64) { events = append(events, fmt.Sprintf("ack %d", id)) })

			whole := toIngest(t, chg("raw.orders", rowchange.OpInsert, 3, "a", "0/2"))
			whole.Batch.Seq, whole.Batch.Staged = 9, staged
			if err := w.Run(context.Background(), chanIngest(t, []Ingest{
				partialIngest(t, 1, 7, staged), partialIngest(t, 2, 8, staged), whole,
			})); err != nil {
				t.Fatalf("Run: %v", err)
			}
			want := []string{"commit", "ack 7", "ack 8"}
			if staged { // each batch is its own cycle
				want = []string{"commit 7", "ack 7", "commit 8", "ack 8", "commit 9"}
			}
			if !slices.Equal(events, want) {
				t.Fatalf("events %v, want %v", events, want)
			}
		})
	}
}

// A partial batch whose commit failed stays with the coordinator.
func TestAPartialBatchIsNotAckedWhenItsCommitFails(t *testing.T) {
	w := New(Config{MaxRows: 100, MaxInterval: time.Hour})
	regTable(t, w, "raw.orders", CommitterFunc(func(context.Context, *dataplane.Batch) error {
		return errors.New("boom")
	}), dataplane.UpsertMode)
	w.OnMarkerCommitted(func(_ string, id uint64) { t.Errorf("batch %d acked, its commit failed", id) })
	if err := w.Run(context.Background(), chanIngest(t, []Ingest{partialIngest(t, 1, 7, false)})); err == nil {
		t.Fatal("a failed commit must fail the run")
	}
}

// A partial batch the join drops whole is done all the same: no commit
// follows that would free it.
func TestAPartialBatchDroppedByTheJoinIsAcked(t *testing.T) {
	w := New(Config{MaxRows: 100, MaxInterval: time.Hour})
	regTable(t, w, "raw.orders", CommitterFunc(func(context.Context, *dataplane.Batch) error { return nil }), dataplane.UpsertMode)
	w.SetEnricher("raw.orders", dropAll{})
	var acked []uint64
	w.OnMarkerCommitted(func(_ string, id uint64) { acked = append(acked, id) })
	if err := w.Run(context.Background(), chanIngest(t, []Ingest{partialIngest(t, 1, 7, false)})); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !slices.Equal(acked, []uint64{7}) {
		t.Fatalf("acked %v, want [7]", acked)
	}
}

type dropAll struct{}

func (dropAll) EnrichBatch(context.Context, *dataplane.Batch, []string) (*dataplane.Batch, error) {
	return nil, nil
}
