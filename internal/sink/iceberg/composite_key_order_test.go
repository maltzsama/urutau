package iceberg

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go/table"

	"github.com/maltzsama/urutau/core"
	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/internal/transport"
)

// A primary key may list its columns in another order than the table does
// (PRIMARY KEY (b, a) on columns a, b). An update must still remove its own
// old version, and only that one.
func TestUpsertWithKeyDeclaredInAnotherColumnOrder(t *testing.T) {
	schema := core.Schema{PrimaryKey: []string{"b", "a"}, Columns: []core.Column{
		{Name: "a", Type: core.ColumnType{Kind: core.KindInt64}},
		{Name: "b", Type: core.ColumnType{Kind: core.KindInt64}},
		{Name: "v", Type: core.ColumnType{Kind: core.KindInt64}},
	}}
	batch := func(op rowchange.Op, rows ...[3]int64) *dataplane.Batch {
		enc, err := transport.NewRowEncoder(schema, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Release()
		for _, r := range rows {
			for i, v := range r {
				if err := enc.AppendValue(i, v); err != nil {
					t.Fatal(err)
				}
			}
			enc.EndRow(transport.RowMeta{Op: op, Position: "p"})
		}
		return &dataplane.Batch{Table: "pairs", Record: enc.NewRecord(), Watermark: []byte("p"), Mode: dataplane.UpsertMode}
	}
	for _, positional := range []bool{false, true} {
		t.Run(fmt.Sprintf("positional=%v", positional), func(t *testing.T) {
			ctx := context.Background()
			s := hadoopSink(t)
			s.positional = positional
			ref := core.TableRef{Target: "pairs", PrimaryKey: schema.PrimaryKey}
			if err := s.EnsureTable(ctx, ref, schema, nil, core.CastPolicy{}, dataplane.UpsertMode); err != nil {
				t.Fatal(err)
			}
			w, err := s.Writer(ctx, ref, core.CastPolicy{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range []*dataplane.Batch{
				batch(rowchange.OpInsert, [3]int64{1, 200, 10}, [3]int64{200, 1, 20}),
				batch(rowchange.OpUpdate, [3]int64{1, 200, 11}),
			} {
				if err := w.Commit(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			tbl, err := s.cat.LoadTable(ctx, table.Identifier{"raw", "pairs"})
			if err != nil {
				t.Fatal(err)
			}
			_, recs, err := tbl.Scan(table.WithSelectedFields("a", "b", "v")).ToArrowRecords(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for rec, err := range recs {
				if err != nil {
					t.Fatal(err)
				}
				for i := range int(rec.NumRows()) {
					got = append(got, fmt.Sprint(rec.Column(0).(*array.Int64).Value(i), rec.Column(1).(*array.Int64).Value(i), rec.Column(2).(*array.Int64).Value(i)))
				}
				rec.Release()
			}
			slices.Sort(got)
			if want := []string{"1 200 11", "200 1 20"}; !slices.Equal(got, want) {
				t.Fatalf("rows (a b v) = %q, want %q", got, want)
			}
		})
	}
}
