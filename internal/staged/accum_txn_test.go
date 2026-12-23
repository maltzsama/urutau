package staged

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/maltzsama/urutau/dataplane"
)

func oneRow() arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.DefaultAllocator,
		arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil))
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	return b.NewRecordBatch()
}

// A concatenation ends where its last batch does, and is as old as its first.
func TestConcatKeepsTheTransactionAndArrivalOfItsEnds(t *testing.T) {
	first := &dataplane.Batch{Record: oneRow(), TxnOpen: false, Arrival: dataplane.Arrival{First: 3, Last: 3, Safe: "0/10"}}
	last := &dataplane.Batch{Record: oneRow(), TxnOpen: true, Arrival: dataplane.Arrival{First: 5, Last: 6, Safe: "0/20"}}
	defer first.Release()
	defer last.Release()
	for _, tc := range []struct {
		in   []*dataplane.Batch
		open bool
		want dataplane.Arrival
	}{
		{[]*dataplane.Batch{last}, true, last.Arrival},
		{[]*dataplane.Batch{first, last}, true, dataplane.Arrival{First: 3, Last: 6, Safe: "0/10"}},
	} {
		got, err := Concat(tc.in)
		if err != nil {
			t.Fatal(err)
		}
		if got.TxnOpen != tc.open || got.Arrival != tc.want {
			t.Errorf("Concat of %d: TxnOpen=%v arrival=%+v, want %v %+v", len(tc.in), got.TxnOpen, got.Arrival, tc.open, tc.want)
		}
		got.Release()
	}
}
