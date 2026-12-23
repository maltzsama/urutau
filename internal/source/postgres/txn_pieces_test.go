package postgres

import (
	"context"
	"testing"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/internal/transport"
	"github.com/maltzsama/urutau/position"
	"github.com/maltzsama/urutau/source"
)

// skippedOnResume is the worker's covered rule (batchReceiver.covered) for a
// table committed at the position the stream resumes from.
func skippedOnResume(t *testing.T, b *dataplane.Batch, resume *position.LSN) bool {
	t.Helper()
	br, err := transport.NewBatchReader(b.Record, nil)
	if err != nil {
		t.Fatal(err)
	}
	high, err := position.ParseLSN(br.Position(br.NumRows() - 1))
	if err != nil {
		t.Fatal(err)
	}
	c := high.Compare(resume)
	if b.Partial {
		return c < 0
	}
	return c <= 0
}

// The first transaction after a restart is new to every table: none of its
// records may pass for one a table committed before the restart.
func TestFirstTransactionAfterAResumeIsNotCovered(t *testing.T) {
	cases := []struct {
		name         string
		rowsA, rowsB int
	}{
		{"two tables", 1, 1},
		{"one table cut into records", maxDirectRows + 10, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resume := position.MustLSN("0/10")
			out := make(chan *dataplane.Batch, 8)
			st := orderState()
			refA := source.TableRef{Source: "shop.a", Target: "raw.a", PrimaryKey: []string{"id"}}
			refB := source.TableRef{Source: "shop.b", Target: "raw.b", PrimaryKey: []string{"id"}}
			r := directReader(out, st, refA, true)
			r.cfg.Schemas[refB.Target] = testSchema(st, refB.PrimaryKey)
			r.SetResume(resume.String())
			entryA := r.relByID[1]
			entryB := entryA
			entryB.ref = refB
			for i, n := range []int{tc.rowsA, tc.rowsB} {
				entry := []relEntry{entryA, entryB}[i]
				for id := range n {
					if err := r.appendChange(entry, rowchange.OpInsert, rowPos(st, map[string]any{"id": int64(id)}), nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := r.closeTxn(context.Background(), *position.MustLSN("0/20")); err != nil {
				t.Fatal(err)
			}
			for len(out) > 0 {
				b := <-out
				if last := len(out) == 0; b.TxnOpen == last {
					t.Errorf("%s: TxnOpen=%v, want it on every record but the transaction's last", b.Table, b.TxnOpen)
				}
				if skippedOnResume(t, b, resume) {
					t.Errorf("%s: %d rows of a new transaction pass for already committed", b.Table, b.Record.NumRows())
				}
				b.Release()
			}
		})
	}
}
