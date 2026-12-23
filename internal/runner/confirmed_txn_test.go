package runner

import (
	"testing"
	"time"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/internal/transport"
	"github.com/maltzsama/urutau/position"
	"github.com/maltzsama/urutau/source"
)

type lsnSource struct{ source.Source }

func (lsnSource) ParsePosition(s string) (position.Position, error) { return position.ParseLSN(s) }

func deliver(t *testing.T, rl *relay, table, pos string, open bool) {
	t.Helper()
	changes := []rowchange.Change{{
		Op: rowchange.OpInsert, Table: table, Key: []any{int64(1)},
		After: map[string]any{"id": int64(1)}, Position: pos, IngestTS: time.Now(),
	}}
	rec, err := transport.RecordFromChanges(changes, transport.InferSchemaFromChanges(changes), nil)
	if err != nil {
		t.Fatal(err)
	}
	b := &dataplane.Batch{Table: table, Record: rec, TxnOpen: open}
	defer b.Release()
	rl.deliverNote(b)
}

// The collapsed mode: a transaction's first table is committed before the
// second one is read (#926).
func TestCollapsedConfirmedPositionWaitsForTheWholeTransaction(t *testing.T) {
	r := &Runner{committedPositions: map[string]position.Position{}, delivered: map[string]position.Position{}}
	rl := newRelay(nil, nil, r.deliverFunc(lsnSource{}))

	deliver(t, rl, "raw.a", "0/50", true)
	r.updateCommitted("raw.a", position.MustLSN("0/50"))
	if got := r.confirmedPosition(); got != nil && got.Compare(position.MustLSN("0/50")) >= 0 {
		t.Fatalf("confirmed = %v with raw.b's rows at 0/50 not read yet", got)
	}

	deliver(t, rl, "raw.b", "0/50", false)
	if got := r.confirmedPosition(); got != nil && got.Compare(position.MustLSN("0/50")) >= 0 {
		t.Fatalf("confirmed = %v with raw.b's rows at 0/50 uncommitted", got)
	}
	r.updateCommitted("raw.b", position.MustLSN("0/50"))
	if got := r.confirmedPosition(); got == nil || got.String() != "0/50" {
		t.Fatalf("confirmed = %v, want 0/50", got)
	}
}
