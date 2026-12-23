// Control-plane wire helpers: schemas and chunk bounds travel as Arrow IPC
// bytes, not JSON. Communication is Arrow end to end — the data plane
// (Flight batches) and the control payloads share one encoding discipline.
package transport

import (
	"bytes"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/maltzsama/urutau/core"
)

// EncodeTableSchema serializes the table's data columns as an Arrow IPC
// schema-only stream. Metadata wire columns are excluded — this is the
// TABLE schema, not the batch wire schema.
func EncodeTableSchema(cs core.Schema) ([]byte, error) {
	fields := make([]arrow.Field, 0, len(cs.Columns))
	for _, col := range cs.Columns {
		if isReservedColumnName(col.Name) {
			return nil, fmt.Errorf("transport: schema: column %q is reserved (wire metadata)", col.Name)
		}
		af, err := columnToArrowField(col)
		if err != nil {
			return nil, fmt.Errorf("transport: schema: column %q: %w", col.Name, err)
		}
		fields = append(fields, af)
	}
	return marshalArrowSchema(arrow.NewSchema(fields, nil))
}

// DecodeTableSchema reverses EncodeTableSchema. The primary key is not part
// of the Arrow schema — the caller fills it from the assignment's
// primary_key list.
func DecodeTableSchema(b []byte) (core.Schema, error) {
	schema, err := unmarshalArrowSchema(b)
	if err != nil {
		return core.Schema{}, err
	}
	cs := core.Schema{Columns: make([]core.Column, 0, len(schema.Fields()))}
	for _, f := range schema.Fields() {
		if isMetadataColumn(f.Name) {
			continue
		}
		ct, err := fieldTypeToCore(f)
		if err != nil {
			return core.Schema{}, fmt.Errorf("transport: schema field %q: %w", f.Name, err)
		}
		ct.Nullable = f.Nullable
		cs.Columns = append(cs.Columns, core.Column{Name: f.Name, Type: ct})
	}
	return cs, nil
}

// EncodeBounds serializes chunk bounds as a one-or-two-row Arrow record:
// row 0 is the low tuple, row 1 the high tuple (absent for the open-high
// last chunk; nil low with non-nil high is an error). Column types are
// inferred from the values — the PK tuple's native types survive the wire.
func EncodeBounds(low, high []any) ([]byte, error) {
	if low == nil && high != nil {
		return nil, fmt.Errorf("transport: bounds: nil low with non-nil high is not representable (row 0 is the low slot)")
	}
	width := len(low)
	if high != nil && len(high) > width {
		width = len(high)
	}
	types := make([]arrow.DataType, width)
	for j := 0; j < width; j++ {
		dt, err := inferBoundType(low, high, j)
		if err != nil {
			return nil, err
		}
		types[j] = dt
	}
	fields := make([]arrow.Field, width)
	for j := range fields {
		fields[j] = arrow.Field{Name: fmt.Sprintf("pk%d", j), Type: types[j], Nullable: true}
	}
	schema := arrow.NewSchema(fields, nil)
	bldrs := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bldrs.Release()

	// normalizeBound widens unsigned 32-bit values to int64 in step with
	// inferArrowType's type choice (RV-05): type AND value must normalize
	// together or appendTypedValue sees a uint32 against an int64 target.
	normalizeBound := func(v any) any {
		switch t := v.(type) {
		case uint32:
			return int64(t)
		case uint:
			return int64(t)
		default:
			return v
		}
	}

	rows := make([][]any, 0, 2)
	if low != nil {
		rows = append(rows, low)
	}
	if high != nil {
		rows = append(rows, high)
	}
	for i := range rows {
		for j := 0; j < width; j++ {
			var v any
			if j < len(rows[i]) {
				v = normalizeBound(rows[i][j])
			}
			ct, err := arrowTypeToCore(types[j])
			if err != nil {
				return nil, fmt.Errorf("transport: bounds col %d: %w", j, err)
			}
			if err := appendTypedValue(bldrs.Field(j), ct, v); err != nil {
				return nil, fmt.Errorf("transport: bounds row %d col %d: %w", i, j, err)
			}
		}
	}
	rec := bldrs.NewRecordBatch()
	defer rec.Release()
	return marshalArrowRecord(schema, rec)
}

// DecodeBounds reverses EncodeBounds: one []any per row, in tuple order.
func DecodeBounds(b []byte) ([][]any, error) {
	if len(b) == 0 {
		return nil, nil
	}
	r, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, fmt.Errorf("transport: bounds ipc: %w", err)
	}
	defer r.Release()
	// The reader owns the record: r.Release releases it.
	rec, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("transport: bounds read: %w", err)
	}

	schema := rec.Schema()
	rowTypes := make([]core.ColumnType, rec.NumCols())
	for j := 0; j < int(rec.NumCols()); j++ {
		ct, err := arrowTypeToCore(schema.Field(j).Type)
		if err != nil {
			return nil, fmt.Errorf("transport: bounds col %d: %w", j, err)
		}
		rowTypes[j] = ct
	}
	rows := make([][]any, 0, rec.NumRows())
	for i := 0; i < int(rec.NumRows()); i++ {
		tuple := make([]any, rec.NumCols())
		for j := 0; j < int(rec.NumCols()); j++ {
			v, err := readTypedValue(rec.Column(j), rowTypes[j], i)
			if err != nil {
				return nil, fmt.Errorf("transport: bounds row %d col %d: %w", i, j, err)
			}
			tuple[j] = v
		}
		rows = append(rows, tuple)
	}
	return rows, nil
}

// marshalArrowSchema writes a schema-only IPC stream (no records).
func marshalArrowSchema(schema *arrow.Schema) ([]byte, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("transport: schema ipc: %w", err)
	}
	return buf.Bytes(), nil
}

func unmarshalArrowSchema(b []byte) (*arrow.Schema, error) {
	r, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, fmt.Errorf("transport: schema ipc: %w", err)
	}
	defer r.Release()
	return r.Schema(), nil
}

func marshalArrowRecord(schema *arrow.Schema, rec arrow.RecordBatch) ([]byte, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Write(rec); err != nil {
		return nil, fmt.Errorf("transport: record ipc: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("transport: record ipc close: %w", err)
	}
	return buf.Bytes(), nil
}

// EncodeRecord serializes an existing wire-schema RecordBatch to IPC bytes
// without re-encoding from rows. The coordinator's batch-native pump uses
// it to forward a source batch whole — one serialize per batch instead of
// one per row (G0/M4).
func EncodeRecord(rec arrow.RecordBatch) ([]byte, error) {
	return marshalArrowRecord(rec.Schema(), rec)
}

// inferBoundType picks a column's Arrow type from the first non-nil cell
// across both bound tuples. An all-null column decodes as Null — the caller
// reads nil for every cell, so the exact type is irrelevant.
func inferBoundType(low, high []any, j int) (arrow.DataType, error) {
	for _, row := range [][]any{low, high} {
		if j < len(row) && row[j] != nil {
			return inferArrowType(row[j])
		}
	}
	return arrow.Null, nil
}

func inferArrowType(v any) (arrow.DataType, error) {
	switch v.(type) {
	case bool:
		return arrow.FixedWidthTypes.Boolean, nil
	case int32:
		return arrow.PrimitiveTypes.Int32, nil
	case int64:
		return arrow.PrimitiveTypes.Int64, nil
	case int:
		return arrow.PrimitiveTypes.Int64, nil
	// Bounds are PK tuples: unsigned values normalize to the signed
	// widening type at the SOURCE (RV-05) so both encode and decode only
	// ever speak types the canonical codec understands. uint64 keeps its
	// own type — the full-range unsigned space has no lossless signed
	// widening.
	case uint32, uint:
		return arrow.PrimitiveTypes.Int64, nil
	case uint64:
		return arrow.PrimitiveTypes.Uint64, nil
	case float32:
		return arrow.PrimitiveTypes.Float32, nil
	case float64:
		return arrow.PrimitiveTypes.Float64, nil
	case string:
		return arrow.BinaryTypes.String, nil
	case []byte:
		return arrow.BinaryTypes.Binary, nil
	case time.Time:
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, nil
	default:
		return nil, fmt.Errorf("transport: bounds: unsupported value type %T", v)
	}
}
