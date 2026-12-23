package catalog

import (
	"testing"

	"github.com/maltzsama/urutau/core"
)

// 033/035: an unmappable Postgres type (geometry) maps to KindUnknown with
// its provenance — the validation error must be able to name it.
func TestMapColumnTypeOpaqueProvenance(t *testing.T) {
	st := TableState{Columns: []Column{
		{Name: "loc", DataType: "geometry"},
	}}
	cs, err := CanonicalSchema(&st)
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	col, ok := cs.Column("loc")
	if !ok {
		t.Fatal("column loc missing")
	}
	if col.Type.Kind != core.KindUnknown {
		t.Fatalf("loc mapped to %v, want KindUnknown", col.Type.Kind)
	}
	if col.Type.Opaque == nil || col.Type.Opaque.TypeName == "" || col.Type.Opaque.VendorName != "postgres" {
		t.Fatalf("loc opaque = %+v, want provenance with vendor postgres", col.Type.Opaque)
	}
}

// 033 §6.2 acceptance: an interval column maps to KindString (text-encoded
// by pgoutput). A declared cast to string is a no-op (KindString → KindString).
func TestIntervalEscapeValveEndToEnd(t *testing.T) {
	st := TableState{Columns: []Column{{Name: "duration", DataType: "interval"}}}
	cs, err := CanonicalSchema(&st)
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}

	// No cast: interval resolves to KindString directly.
	var noCast core.CastPolicy
	resolved, _, err := noCast.Resolve(cs)
	if err != nil {
		t.Fatalf("interval resolve: %v", err)
	}
	col, _ := resolved.Column("duration")
	if col.Type.Kind != core.KindString {
		t.Fatalf("duration = %v, want KindString", col.Type.Kind)
	}
}

// A present but unparseable numeric precision/scale is an error, not a
// silent 0 (which would look like a legitimate default).
func TestParseNumericPrecisionErrors(t *testing.T) {
	if _, _, err := parseNumericPrecision("numeric(bad,2)"); err == nil {
		t.Fatal("unparseable precision must error")
	}
	if _, _, err := parseNumericPrecision("numeric(1,bad)"); err == nil {
		t.Fatal("unparseable scale must error")
	}
	if _, _, err := parseNumericPrecision("numeric(1,2,3)"); err == nil {
		t.Fatal("malformed numeric with extra parts must error")
	}
	// Plain numeric (no precision) is a legitimate default.
	p, s, err := parseNumericPrecision("numeric")
	if err != nil || p != 0 || s != 0 {
		t.Fatalf("plain numeric = %d,%d err=%v, want 0,0", p, s, err)
	}
	// Valid precision/scale parses.
	p, s, err = parseNumericPrecision("numeric(10,2)")
	if err != nil || p != 10 || s != 2 {
		t.Fatalf("numeric(10,2) = %d,%d err=%v", p, s, err)
	}
}

// A modified type (varchar(n), char(n), timestamp(p), numeric(p,s)) must map
// from its BASE name, not fall to KindUnknown (issue #561).
func TestMapColumnTypeModifiedTypes(t *testing.T) {
	cases := []struct {
		base, raw string
		want      core.Kind
	}{
		{"character varying", "character varying(64)", core.KindString},
		{"character", "character(10)", core.KindString},
		{"timestamp without time zone", "timestamp(3) without time zone", core.KindTimestamp},
		{"timestamp with time zone", "timestamp(6) with time zone", core.KindTimestampTZ},
		{"time without time zone", "time(3) without time zone", core.KindTime},
		{"numeric", "numeric(10,2)", core.KindDecimal},
	}
	for _, c := range cases {
		ct, err := mapColumnType(c.base, c.raw)
		if err != nil {
			t.Fatalf("%s: %v", c.base, err)
		}
		if ct.Kind != c.want {
			t.Errorf("%s -> %v, want %v", c.base, ct.Kind, c.want)
		}
	}
	nc, _ := mapColumnType("numeric", "numeric(10,2)")
	if nc.Precision != 10 || nc.Scale != 2 {
		t.Errorf("numeric(10,2) = (%d,%d), want (10,2)", nc.Precision, nc.Scale)
	}
}

// A column that accepts NULL in the source must stay nullable in the
// canonical schema: the sink creates a non-nullable one as required, and the
// first NULL then has no representation there.
func TestCanonicalSchemaCarriesNullability(t *testing.T) {
	cs, err := CanonicalSchema(&TableState{
		Columns: []Column{
			{Name: "id", DataType: "bigint", NotNull: true},
			{Name: "amount", DataType: "double precision"},
			{Name: "shape", DataType: "geometry"},
		},
		PKColumns: []int{0},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"id": false, "amount": true, "shape": true} {
		col, ok := cs.Column(name)
		if !ok {
			t.Fatalf("column %s missing", name)
		}
		if col.Type.Nullable != want {
			t.Errorf("column %s: Nullable = %v, want %v", name, col.Type.Nullable, want)
		}
	}
}
