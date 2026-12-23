package iceberg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/codec"
	"github.com/apache/iceberg-go/table"

	"github.com/maltzsama/urutau/core"
	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/snapshot"
	"github.com/maltzsama/urutau/sink"

	"github.com/maltzsama/urutau/internal/sink/iceberg/convert"
)

// TableWriter is the Iceberg staging writer: the worker writes parquet and
// hands the coordinator an opaque descriptor, which commits the cycle
// (WK-001 C5).
var _ sink.StagingWriter = (*TableWriter)(nil)

// Sink is the Iceberg staged committer: the coordinator hands it a cycle's
// descriptors and it commits them as one unit (WK-001 C5).
var _ sink.StagedCommitter = (*Sink)(nil)

// The descriptor is framed by a leading magic byte so a malformed or foreign
// payload is rejected before decoding. stagedMagicV3 is the current format, its
// schema fingerprint a structural hash (not iceberg.Schema.String());
// stagedMagicV2 (the string fingerprint) and stagedMagic (the pre-fingerprint
// format released in 0.2.0) are still accepted on decode, so an older worker's
// descriptor reaching a newer coordinator does not stall a staged cycle.
const (
	stagedMagic   = 0x57 // 'W' — legacy (no spec/schema fingerprint)
	stagedMagicV2 = 0x58 // 'X' — fingerprinted (iceberg.Schema.String())
	stagedMagicV3 = 0x59 // 'Y' — fingerprinted (structural hash)
)

// rejectLegacyStaged makes decodeStaged reject the pre-fingerprint descriptor
// format (magic 0x57). It is the kill switch for the rolling-upgrade window:
// once every worker is past the upgrade, an operator can set
// URUTAU_ICEBERG_REJECT_LEGACY_STAGED=1 so a stale legacy descriptor fails
// loudly instead of being silently accepted. It is a var, not a const, so a
// test can flip it.
var rejectLegacyStaged = os.Getenv("URUTAU_ICEBERG_REJECT_LEGACY_STAGED") == "1"

// stagedPayload is the decoded form of a WriteStaged descriptor: the delete
// files and the data files one delivery produced, plus the snapshot state
// the batch carried. The coordinator aggregates the deletes of a whole cycle
// into one delete commit and the appends into one append commit (WK-001 C5).
type stagedPayload struct {
	deletes         []iceberg.DataFile
	appends         []iceberg.DataFile
	snapshotState   string
	snapshotPending []uint32
}

// WriteStaged writes the batch's data files WITHOUT committing them and
// returns an opaque descriptor for CommitStaged. It is the Flink
// IcebergStreamWriter half of the model: the worker owns parquet writing,
// the coordinator owns the single catalog commit per cycle.
//
// The upsert path stages equality-delete files (a transaction that is never
// committed) plus the data files; the append path stages data files only.
// Nothing is visible in the table until CommitStaged. A worker that dies
// after writing leaves orphan parquet files, never referenced — the Flink
// behavior, not corruption.
func (w *TableWriter) WriteStaged(ctx context.Context, b *dataplane.Batch) ([]byte, error) {
	tbl, err := w.cat.LoadTable(ctx, w.ident)
	if err != nil {
		return nil, fmt.Errorf("iceberg: load %v: %w", w.ident, err)
	}
	spec, schema, version := tbl.Spec(), tbl.Schema(), tbl.Metadata().Version()

	payload := stagedPayload{snapshotState: b.SnapshotState, snapshotPending: b.SnapshotPending}

	if b.Mode != dataplane.UpsertMode {
		// Append mode: the worker has already decided which rows an
		// append-only table carries — a delete that DOES carry an image is
		// written as its before-image row (DELETE IMAGE CONTRACT). Splitting
		// here would route those rows into the delete bucket append mode never
		// reads and drop them, so the whole batch is appended as-is. Mirrors
		// Commit.
		if b.Record != nil && b.Record.NumRows() > 0 {
			rec, err := w.projectRecord(ctx, b)
			if err != nil {
				return nil, err
			}
			defer rec.Release()
			files, err := w.writeDataFiles(ctx, tbl, rec)
			if err != nil {
				return nil, err
			}
			payload.appends = files
		}
		return encodeStaged(payload, spec, schema, version)
	}

	upsertBatch, deleteBatch, err := convert.SplitByOp(ctx, b)
	if err != nil {
		return nil, err
	}
	if upsertBatch != nil {
		defer upsertBatch.Release()
	}
	if deleteBatch != nil {
		defer deleteBatch.Release()
	}

	keys, err := convert.ExtractKeys([]*dataplane.Batch{upsertBatch, deleteBatch}, w.delCols)
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 {
		rec, err := w.deleteRecord(keys)
		if err != nil {
			return nil, err
		}
		defer rec.Release()
		// WriteEqualityDeletes writes the delete files and stages them on
		// the transaction; we never commit it — CommitStaged does.
		files, err := tbl.NewTransaction().WriteEqualityDeletes(ctx, w.eqIDs, oneBatch(rec))
		if err != nil {
			return nil, fmt.Errorf("iceberg: stage deletes %v: %w", w.ident, err)
		}
		payload.deletes = files
	}
	if upsertBatch != nil && upsertBatch.Record.NumRows() > 0 {
		rec, err := w.projectRecord(ctx, upsertBatch)
		if err != nil {
			return nil, err
		}
		defer rec.Release()
		files, err := w.writeDataFiles(ctx, tbl, rec)
		if err != nil {
			return nil, err
		}
		payload.appends = files
	}
	return encodeStaged(payload, spec, schema, version)
}

// writeDataFiles writes one projected record to parquet through the upstream
// WriteRecords — the same path AppendTable uses, so file location, rolling by
// target size, partition fanout and per-column stats are all honored — and
// returns the resulting DataFiles without committing. The record stays the
// caller's to release.
func (w *TableWriter) writeDataFiles(ctx context.Context, tbl *table.Table, rec arrow.RecordBatch) ([]iceberg.DataFile, error) {
	var files []iceberg.DataFile
	opts := []table.WriteRecordOption{}
	if w.targetFileSize > 0 {
		opts = append(opts, table.WithTargetFileSize(w.targetFileSize))
	}
	// WriteRecords releases each batch it consumes, so the iterator retains the
	// record as it hands it over. When the write fails before reading it,
	// nothing is retained.
	records := func(yield func(arrow.RecordBatch, error) bool) {
		rec.Retain()
		yield(rec, nil)
	}
	for df, err := range table.WriteRecords(ctx, tbl, rec.Schema(), records, opts...) {
		if err != nil {
			return nil, fmt.Errorf("iceberg: write records %v: %w", w.ident, err)
		}
		files = append(files, df)
	}
	return files, nil
}

// CommitStaged commits one cycle's descriptors as a single unit: every delete
// file and every data file of the cycle land in ONE RowDelta, with the cycle's
// position on that same commit (WK-001 §4.2 invariants 3 and 4). One RowDelta
// is the atomic unit — a crash between a separate delete commit and append
// commit would leave the deletes visible without their fresh rows. Within the
// snapshot every file shares the snapshot's sequence, so the equality delete
// (sequence S) applies only to rows written before it (sequence < S) and never
// erases the rows committed with it.
//
// The snapshot state travels in the descriptors; the last non-empty one wins
// (all deliveries of a binlog batch share it).
func (s *Sink) CommitStaged(ctx context.Context, ref core.TableRef, staged [][]byte, pos string) error {
	ident := s.ident(ref.Target)
	tbl, err := s.cat.LoadTable(ctx, ident)
	if err != nil {
		return fmt.Errorf("iceberg: load %v: %w", ident, err)
	}
	spec, schema, version := tbl.Spec(), tbl.Schema(), tbl.Metadata().Version()

	var (
		deletes   []iceberg.DataFile
		appends   []iceberg.DataFile
		snapState string
		snapPend  []uint32
	)
	for _, d := range staged {
		p, err := decodeStaged(d, spec, schema, version)
		if err != nil {
			return fmt.Errorf("iceberg: staged %v: %w", ident, err)
		}
		deletes = append(deletes, p.deletes...)
		appends = append(appends, p.appends...)
		if p.snapshotState != "" {
			snapState = p.snapshotState
		}
		if p.snapshotPending != nil {
			snapPend = p.snapshotPending
		}
	}
	if len(deletes) == 0 && len(appends) == 0 {
		// The cycle carried no data (e.g. an append-mode delete dropped by
		// the worker): still record the position so the resume advances past
		// it, instead of re-reading the same event on every boot.
		if pos == "" && snapState == "" && snapPend == nil {
			return nil
		}
		return s.commitStagedProps(ctx, ident, pos, snapState, snapPend)
	}
	return s.commitStaged(ctx, ident, deletes, appends, pos, snapState, snapPend)
}

// commitStagedProps records a cycle's position and snapshot state when the
// cycle carried no data files, retrying the catalog on a retryable error.
func (s *Sink) commitStagedProps(ctx context.Context, ident table.Identifier, pos, snapshotState string, snapshotPending []uint32) error {
	p := props(pos)
	addSnapshotProps(p, snapshotState, snapshotPending)

	var lastErr error
	for attempt := 0; attempt < maxCommitTries; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, backoffDuration(stagedBackoff, attempt)); err != nil {
				return err
			}
		}
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			if !isRetryableError(err) {
				return err
			}
			lastErr = err
			continue
		}
		txn := tbl.NewTransaction()
		if err := txn.SetProperties(p); err != nil {
			return err
		}
		if _, err := txn.Commit(ctx); err != nil {
			if !isRetryableError(err) {
				return err
			}
			lastErr = err
			continue
		}
		return nil
	}
	return fmt.Errorf("%w: staged property commit on %v: %w", ErrCommitExhausted, ident, lastErr)
}

// commitStaged commits a cycle's delete AND data files as ONE atomic snapshot
// with the cycle's position, retrying the catalog on a retryable error. One
// RowDelta carrying both kinds is the atomic unit: a crash between a separate
// delete commit and append commit would leave the deletes visible without
// their fresh rows. Within the snapshot every file shares the snapshot's
// sequence, so the equality delete (sequence S) applies only to rows written
// before it (sequence < S) and never erases the rows committed with it.
func (s *Sink) commitStaged(ctx context.Context, ident table.Identifier, deletes, appends []iceberg.DataFile, pos, snapshotState string, snapshotPending []uint32) error {
	// The cycle's identity rides the snapshot properties so a retry after a
	// lost catalog response can tell the commit already landed instead of
	// re-adding the same files — appends are not idempotent (issue #123).
	key := cycleKey(deletes, appends, pos)
	p := props(pos)
	addSnapshotProps(p, snapshotState, snapshotPending)
	p[propCycle] = key

	var lastErr error
	for attempt := 0; attempt < maxCommitTries; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, backoffDuration(stagedBackoff, attempt)); err != nil {
				return err
			}
		}
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			if !isRetryableError(err) {
				return err
			}
			lastErr = err
			continue
		}
		if cycleCommitted(tbl.Properties(), tbl.CurrentSnapshot(), key) {
			return nil // a previous attempt's commit landed
		}
		txn := tbl.NewTransaction()
		rd := txn.NewRowDelta(p)
		if len(deletes) > 0 {
			rd.AddDeletes(deletes...)
		}
		if len(appends) > 0 {
			rd.AddRows(appends...)
		}
		if err := rd.Commit(ctx); err != nil {
			if !isRetryableError(err) {
				return err
			}
			lastErr = err
			continue
		}
		// The position is also a table property (the fast read path); it is
		// already in the snapshot summary, so losing this commit only costs
		// the walk-back.
		if err := txn.SetProperties(p); err != nil {
			return err
		}
		if _, err := txn.Commit(ctx); err != nil {
			if !isRetryableError(err) {
				return err
			}
			lastErr = err
			continue
		}
		return nil
	}
	return fmt.Errorf("%w: staged commit on %v: %w", ErrCommitExhausted, ident, lastErr)
}

// maxCommitTries and stagedBackoff mirror the TableWriter's retry policy for
// the staged commit path (the writer's fields are per-writer; the sink's
// committer has none).
const maxCommitTries = 5

var stagedBackoff = 200 * time.Millisecond

// addSnapshotProps merges the resumable-backfill state into the commit
// properties, matching the TableWriter's own commit paths.
func addSnapshotProps(p iceberg.Properties, state string, pending []uint32) {
	if state != "" {
		p[snapshot.PropSnapshotState] = state
	}
	if pending != nil {
		p[snapshot.PropSnapshotPending] = snapshot.EncodePending(pending)
	}
}

// cycleKey is a stable identity for one staged cycle: its file paths plus the
// position. It is written to the commit's snapshot properties so a retry can
// detect that a previous attempt already committed (issue #123).
func cycleKey(deletes, appends []iceberg.DataFile, pos string) string {
	h := sha256.New()
	for _, df := range deletes {
		_, _ = h.Write([]byte(df.FilePath()))
		_, _ = h.Write([]byte{0})
	}
	for _, df := range appends {
		_, _ = h.Write([]byte(df.FilePath()))
		_, _ = h.Write([]byte{0})
	}
	_, _ = h.Write([]byte(pos))
	return hex.EncodeToString(h.Sum(nil))
}

// cycleCommitted reports whether the cycle is already durable. The cycle key
// (a hash of its files and position) is the identity: it is written both to
// the commit's snapshot summary and to the table properties, so a retry is
// detected even after a maintenance commit has moved the head — appends are
// not idempotent, so a re-add would duplicate rows. Two distinct cycles never
// share a key, so the position alone is NOT a valid signal (every snapshot
// chunk carries the snapshot's low watermark). Pure, for tests.
func cycleCommitted(props iceberg.Properties, head *table.Snapshot, key string) bool {
	if key != "" && props[propCycle] == key {
		return true
	}
	return head != nil && head.Summary != nil && head.Summary.Properties[propCycle] == key
}

// encodeStaged frames a payload as its opaque descriptor: a magic byte, a
// fingerprint of the partition spec and schema the files were encoded against,
// the snapshot state (string + pending list) and two length-prefixed file
// lists (deletes, appends).
func encodeStaged(p stagedPayload, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte(stagedMagicV3)
	// The decoder re-supplies the table's CURRENT spec and schema; a change
	// between staging and commit makes iceberg-go's codec silently mis-type
	// partition values, so fingerprint both and reject a mismatch loudly
	// (issue #124).
	writeUint32(&buf, uint32(spec.ID()))
	writeString(&buf, schemaFingerprint(schema))
	writeString(&buf, p.snapshotState)
	writeUint32List(&buf, p.snapshotPending)
	if err := writeFileList(&buf, p.deletes, spec, schema, version); err != nil {
		return nil, err
	}
	if err := writeFileList(&buf, p.appends, spec, schema, version); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// schemaString renders a schema for the legacy v2 descriptor fingerprint. A
// nil schema (tests, or an unpartitioned edge) is the empty string. New
// descriptors use schemaFingerprint instead.
func schemaString(schema *iceberg.Schema) string {
	if schema == nil {
		return ""
	}
	return schema.String()
}

// schemaFingerprint is a structural hash of a schema's field IDs, names and
// types (pre-order, descending into nested types), used as the descriptor's
// schema fingerprint. It deliberately does NOT use iceberg.Schema.String():
// that is iceberg-go's own formatting, so a formatting change in a library
// upgrade would change the fingerprint and reject every in-flight descriptor
// for no correctness gain. A nil schema is the empty string.
func schemaFingerprint(schema *iceberg.Schema) string {
	if schema == nil {
		return ""
	}
	h := sha256.New()
	fingerprintFields(h, schema.Fields())
	return hex.EncodeToString(h.Sum(nil))
}

// fingerprintFields writes one level of fields into h, then recurses into a
// struct/list/map field's nested fields. The \x1f and \x1e separators keep
// adjacent fields unambiguous.
func fingerprintFields(h hash.Hash, fields []iceberg.NestedField) {
	for _, f := range fields {
		// hash.Hash.Write never returns an error; the formatting cannot fail.
		_, _ = fmt.Fprintf(h, "%d\x1f%s\x1f%s\x1f%t\x1e", f.ID, f.Name, fingerprintType(f.Type), f.Required)
		switch t := f.Type.(type) {
		case *iceberg.StructType:
			fingerprintFields(h, t.FieldList)
		case *iceberg.ListType:
			fingerprintFields(h, []iceberg.NestedField{t.ElementField()})
		case *iceberg.MapType:
			fingerprintFields(h, []iceberg.NestedField{t.KeyField(), t.ValueField()})
		}
	}
}

// fingerprintType renders a type as a stable, structural token rather than
// iceberg-go's String(): primitives by kind (with their parameters), nested
// types by kind only — their fields are written by the caller's recursion.
func fingerprintType(t iceberg.Type) string {
	switch v := t.(type) {
	case iceberg.BooleanType:
		return "boolean"
	case iceberg.Int32Type:
		return "int"
	case iceberg.Int64Type:
		return "long"
	case iceberg.Float32Type:
		return "float"
	case iceberg.Float64Type:
		return "double"
	case iceberg.DateType:
		return "date"
	case iceberg.TimeType:
		return "time"
	case iceberg.TimestampType:
		return "timestamp"
	case iceberg.TimestampTzType:
		return "timestamptz"
	case iceberg.TimestampNsType:
		return "timestamp_ns"
	case iceberg.TimestampTzNsType:
		return "timestamptz_ns"
	case iceberg.StringType:
		return "string"
	case iceberg.UUIDType:
		return "uuid"
	case iceberg.BinaryType:
		return "binary"
	case iceberg.UnknownType:
		return "unknown"
	case iceberg.VariantType:
		return "variant"
	case iceberg.FixedType:
		return fmt.Sprintf("fixed[%d]", v.Len())
	case iceberg.DecimalType:
		return fmt.Sprintf("decimal(%d,%d)", v.Precision(), v.Scale())
	case *iceberg.StructType:
		return "struct"
	case *iceberg.ListType:
		return "list"
	case *iceberg.MapType:
		return "map"
	default:
		return fmt.Sprintf("%T", t)
	}
}

// decodeStaged decodes a descriptor, dispatching on the leading magic: the
// structurally-fingerprinted v3 format, the string-fingerprinted v2 format, or
// the pre-fingerprint legacy one (accepted so a mixed-version rolling upgrade
// keeps committing). spec, schema and version are the table's current ones; the
// fingerprinted formats check them against the fingerprint.
func decodeStaged(data []byte, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) (stagedPayload, error) {
	if len(data) < 1 {
		return stagedPayload{}, fmt.Errorf("staged descriptor: empty")
	}
	switch data[0] {
	case stagedMagicV3:
		return decodeStagedFingerprinted(data[1:], spec, schema, version, schemaFingerprint(schema))
	case stagedMagicV2:
		return decodeStagedFingerprinted(data[1:], spec, schema, version, schemaString(schema))
	case stagedMagic:
		if rejectLegacyStaged {
			return stagedPayload{}, fmt.Errorf("staged descriptor: legacy (pre-fingerprint) format rejected by URUTAU_ICEBERG_REJECT_LEGACY_STAGED")
		}
		return decodeStagedLegacy(data[1:], spec, schema, version)
	default:
		return stagedPayload{}, fmt.Errorf("staged descriptor: bad magic")
	}
}

// decodeStagedFingerprinted decodes a fingerprinted format, rejecting a spec or
// schema drift since staging. schemaFP is the fingerprint the descriptor must
// carry: the structural hash (v3) or iceberg.Schema.String() (v2).
func decodeStagedFingerprinted(body []byte, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int, schemaFP string) (stagedPayload, error) {
	r := bytes.NewReader(body)
	specID, err := readUint32(r)
	if err != nil {
		return stagedPayload{}, err
	}
	if int(specID) != spec.ID() {
		return stagedPayload{}, fmt.Errorf("staged descriptor: partition spec changed since staging (staged %d, table %d)", specID, spec.ID())
	}
	encSchema, err := readString(r)
	if err != nil {
		return stagedPayload{}, err
	}
	if encSchema != schemaFP {
		return stagedPayload{}, fmt.Errorf("staged descriptor: table schema changed since staging")
	}
	return decodeStagedBody(r, spec, schema, version)
}

// decodeStagedLegacy decodes the pre-fingerprint format (0.2.0): state,
// pending, deletes, appends — with no fingerprint to check.
func decodeStagedLegacy(body []byte, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) (stagedPayload, error) {
	return decodeStagedBody(bytes.NewReader(body), spec, schema, version)
}

// decodeStagedBody reads the fields common to both formats from r, positioned
// at the snapshot state.
func decodeStagedBody(r *bytes.Reader, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) (stagedPayload, error) {
	state, err := readString(r)
	if err != nil {
		return stagedPayload{}, err
	}
	pending, err := readUint32List(r)
	if err != nil {
		return stagedPayload{}, err
	}
	deletes, err := readFileList(r, spec, schema, version)
	if err != nil {
		return stagedPayload{}, err
	}
	appends, err := readFileList(r, spec, schema, version)
	if err != nil {
		return stagedPayload{}, err
	}
	return stagedPayload{deletes: deletes, appends: appends, snapshotState: state, snapshotPending: pending}, nil
}

// writeUint32 writes x big-endian into the descriptor buffer.
func writeUint32(buf *bytes.Buffer, x uint32) {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], x)
	buf.Write(n[:])
}

// readUint32 reads a big-endian uint32 from the descriptor reader.
func readUint32(r *bytes.Reader) (uint32, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return 0, fmt.Errorf("staged descriptor: %w", err)
	}
	return binary.BigEndian.Uint32(n[:]), nil
}

// writeString writes a length-prefixed string into the descriptor buffer.
func writeString(buf *bytes.Buffer, s string) {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(s)))
	buf.Write(n[:])
	buf.WriteString(s)
}

// readString reads a length-prefixed string, rejecting a length that exceeds
// the remaining bytes before it drives an allocation.
func readString(r *bytes.Reader) (string, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return "", fmt.Errorf("staged descriptor: %w", err)
	}
	size := int(binary.BigEndian.Uint32(n[:]))
	if size > r.Len() {
		return "", fmt.Errorf("staged descriptor: string length %d exceeds %d remaining bytes", size, r.Len())
	}
	b := make([]byte, size)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", fmt.Errorf("staged descriptor: %w", err)
	}
	return string(b), nil
}

// writeUint32List writes a length-prefixed uint32 list into the descriptor
// buffer.
func writeUint32List(buf *bytes.Buffer, xs []uint32) {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(xs)))
	buf.Write(n[:])
	for _, x := range xs {
		binary.BigEndian.PutUint32(n[:], x)
		buf.Write(n[:])
	}
}

// readUint32List reads a length-prefixed uint32 list, rejecting a count that
// cannot fit in the remaining bytes.
func readUint32List(r *bytes.Reader) ([]uint32, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, fmt.Errorf("staged descriptor: %w", err)
	}
	count := int(binary.BigEndian.Uint32(n[:]))
	// Each entry is 4 bytes: a count that cannot fit in what remains is
	// corrupt, and must not drive an allocation.
	if count > r.Len()/4 {
		return nil, fmt.Errorf("staged descriptor: list count %d exceeds %d remaining bytes", count, r.Len())
	}
	if count == 0 {
		// Preserve "absent" as nil, so the CommitStaged aggregation's
		// "last non-empty wins" works and the empty-cycle guard is reachable.
		return nil, nil
	}
	xs := make([]uint32, 0, count)
	for i := 0; i < count; i++ {
		if _, err := io.ReadFull(r, n[:]); err != nil {
			return nil, fmt.Errorf("staged descriptor: %w", err)
		}
		xs = append(xs, binary.BigEndian.Uint32(n[:]))
	}
	return xs, nil
}

// writeFileList writes a length-prefixed list of DataFiles, each encoded by
// the upstream DataFile codec.
func writeFileList(buf *bytes.Buffer, files []iceberg.DataFile, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) error {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(files)))
	buf.Write(n[:])
	for _, df := range files {
		b, err := codec.EncodeDataFile(df, spec, schema, version)
		if err != nil {
			return fmt.Errorf("iceberg: encode data file: %w", err)
		}
		binary.BigEndian.PutUint32(n[:], uint32(len(b)))
		buf.Write(n[:])
		buf.Write(b)
	}
	return nil
}

// readFileList is the inverse of writeFileList.
func readFileList(r *bytes.Reader, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]iceberg.DataFile, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, fmt.Errorf("staged descriptor: %w", err)
	}
	count := int(binary.BigEndian.Uint32(n[:]))
	// Each entry carries at least its 4-byte length: reject a count that
	// cannot fit before allocating.
	if count > r.Len()/4 {
		return nil, fmt.Errorf("staged descriptor: file count %d exceeds %d remaining bytes", count, r.Len())
	}
	files := make([]iceberg.DataFile, 0, count)
	for i := 0; i < count; i++ {
		if _, err := io.ReadFull(r, n[:]); err != nil {
			return nil, fmt.Errorf("staged descriptor: %w", err)
		}
		size := int(binary.BigEndian.Uint32(n[:]))
		if size > r.Len() {
			return nil, fmt.Errorf("staged descriptor: data file %d length %d exceeds %d remaining bytes", i, size, r.Len())
		}
		b := make([]byte, size)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, fmt.Errorf("staged descriptor: %w", err)
		}
		df, err := codec.DecodeDataFile(b, spec, schema, version)
		if err != nil {
			return nil, fmt.Errorf("iceberg: decode data file: %w", err)
		}
		files = append(files, df)
	}
	return files, nil
}

// props builds the commit properties carrying cdc.position (empty when there
// is no position to advance).
func props(pos string) iceberg.Properties {
	if pos == "" {
		return iceberg.Properties{}
	}
	return iceberg.Properties{propPosition: pos}
}
