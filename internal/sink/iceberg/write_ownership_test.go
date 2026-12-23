package iceberg

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/maltzsama/urutau/core"
)

// countingRecord tracks the net references taken on a record: its creator's
// one, plus every Retain, minus every Release.
type countingRecord struct {
	arrow.RecordBatch
	refs atomic.Int64
}

func (r *countingRecord) Retain()  { r.refs.Add(1); r.RecordBatch.Retain() }
func (r *countingRecord) Release() { r.refs.Add(-1); r.RecordBatch.Release() }

// writeDataFiles borrows the record: the caller releases it, so the write has
// to leave exactly the reference it was handed, although WriteRecords releases
// every batch it consumes. It must leak no buffer either, whether the write
// succeeds or WriteRecords refuses the schema before reading the record.
func TestWriteDataFilesLeavesTheRecordToTheCaller(t *testing.T) {
	ctx := context.Background()
	s := hadoopSink(t)
	ref := createOrders(t, s)
	tw, err := s.Writer(ctx, ref, core.CastPolicy{}, nil)
	if err != nil {
		t.Fatalf("Writer: %v", err)
	}
	w := tw.(*TableWriter)
	tbl, err := s.cat.LoadTable(ctx, w.ident)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}

	cases := []struct {
		name    string
		idType  arrow.DataType
		wantErr bool
	}{
		{"written", arrow.PrimitiveTypes.Int64, false},
		{"incompatible schema", arrow.BinaryTypes.String, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer alloc.AssertSize(t, 0)

			sch := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: tc.idType},
				{Name: "v", Type: arrow.BinaryTypes.String, Nullable: true},
			}, nil)
			b := array.NewRecordBuilder(alloc, sch)
			defer b.Release()
			switch id := b.Field(0).(type) {
			case *array.Int64Builder:
				id.Append(1)
			case *array.StringBuilder:
				id.Append("1")
			}
			b.Field(1).(*array.StringBuilder).Append("a")

			rec := &countingRecord{RecordBatch: b.NewRecordBatch()}
			rec.refs.Store(1)
			defer func() {
				if rec.refs.Load() > 0 {
					rec.Release()
				}
			}()

			files, err := w.writeDataFiles(ctx, tbl, rec)
			if (err != nil) != tc.wantErr {
				t.Fatalf("writeDataFiles: err = %v, want error %v", err, tc.wantErr)
			}
			if !tc.wantErr && len(files) != 1 {
				t.Fatalf("got %d data files, want 1", len(files))
			}
			if got := rec.refs.Load(); got != 1 {
				t.Fatalf("references held after the write = %d, want the caller's 1", got)
			}
		})
	}
}
