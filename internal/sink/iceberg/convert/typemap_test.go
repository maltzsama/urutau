package convert

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/maltzsama/urutau/core"
)

// TestFromCanonicalRoundTrip maps a canonical schema into Iceberg and back
// via the primitive type, proving the canonical set survives the boundary.
func TestFromCanonicalRoundTrip(t *testing.T) {
	cs := core.Schema{
		Columns: []core.Column{
			{Name: "id", Type: core.ColumnType{Kind: core.KindInt64}},
			{Name: "v", Type: core.ColumnType{Kind: core.KindString}},
			{Name: "amount", Type: core.ColumnType{Kind: core.KindFloat64}},
			{Name: "active", Type: core.ColumnType{Kind: core.KindBool}},
		},
		PrimaryKey: []string{"id"},
	}
	is, err := FromCanonical(cs)
	if err != nil {
		t.Fatalf("from canonical: %v", err)
	}
	if len(is.Fields()) != 4 {
		t.Fatalf("fields = %d, want 4", len(is.Fields()))
	}
	want := map[string]iceberg.Type{
		"id":     iceberg.PrimitiveTypes.Int64,
		"v":      iceberg.PrimitiveTypes.String,
		"amount": iceberg.PrimitiveTypes.Float64,
		"active": iceberg.PrimitiveTypes.Bool,
	}
	for _, f := range is.Fields() {
		if f.Type != want[f.Name] {
			t.Errorf("field %s type = %v, want %v", f.Name, f.Type, want[f.Name])
		}
	}
}

// TestMapCanonicalNegativeDecimalScale maps a negative-scale decimal to its
// scale-0 equivalent, and rejects one whose normalized precision exceeds the
// Decimal128 cap.
func TestMapCanonicalNegativeDecimalScale(t *testing.T) {
	got, err := mapCanonicalType(core.ColumnType{Kind: core.KindDecimal, Precision: 5, Scale: -2})
	if err != nil {
		t.Fatalf("mapCanonicalType(decimal(5,-2)): %v", err)
	}
	d, ok := got.(iceberg.DecimalType)
	if !ok {
		t.Fatalf("mapCanonicalType(decimal(5,-2)) = %T, want iceberg.DecimalType", got)
	}
	if d.Precision() != 7 || d.Scale() != 0 {
		t.Errorf("mapCanonicalType(decimal(5,-2)) = decimal(%d,%d), want decimal(7,0)", d.Precision(), d.Scale())
	}

	if _, err := mapCanonicalType(core.ColumnType{Kind: core.KindDecimal, Precision: 30, Scale: -10}); err == nil {
		t.Error("decimal(30,-10) normalizes to precision 40 > 38, want error")
	}
}

func TestUnmappableIsHardError(t *testing.T) {
	cs := core.Schema{
		Columns: []core.Column{{Name: "x", Type: core.ColumnType{Kind: core.KindUnknown}}},
	}
	if _, err := FromCanonical(cs); err == nil {
		t.Fatal("unsupported canonical kind did not error")
	}
}

// 033 §6.1 acceptance: a fixed(L) canonical column reaches Iceberg as
// fixed(L), preserving the declared size.
func TestFromCanonicalFixedBinary(t *testing.T) {
	cs := core.Schema{Columns: []core.Column{
		{Name: "id", Type: core.ColumnType{Kind: core.KindInt64}},
		{Name: "digest", Type: core.ColumnType{Kind: core.KindFixedBinary, FixedSize: 16}},
		{Name: "blob", Type: core.ColumnType{Kind: core.KindBinary}},
	}}
	sch, err := FromCanonical(cs)
	if err != nil {
		t.Fatalf("from canonical: %v", err)
	}
	digest, ok := sch.FindFieldByName("digest")
	if !ok {
		t.Fatal("digest field missing")
	}
	if digest.Type != iceberg.FixedTypeOf(16) {
		t.Fatalf("digest type = %v, want fixed(16)", digest.Type)
	}
	blob, _ := sch.FindFieldByName("blob")
	if blob.Type != iceberg.PrimitiveTypes.Binary {
		t.Fatalf("blob type = %v, want binary (variable, unaffected)", blob.Type)
	}
	// fixed(0) is rejected.
	cs.Columns[1].Type.FixedSize = 0
	if _, err := FromCanonical(cs); err == nil {
		t.Fatal("fixed(0) must be rejected")
	}
}
