package chunk

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
)

// minMaxConnector serves the two queries Partitions runs on an integer key:
// the column's INFORMATION_SCHEMA type and its lowest and highest values.
type minMaxConnector struct {
	dbType   string // the driver's name for the key column's type
	min, max driver.Value
}

func (c minMaxConnector) Connect(context.Context) (driver.Conn, error) { return minMaxConn{c}, nil }
func (c minMaxConnector) Driver() driver.Driver                        { return nil }

type minMaxConn struct{ minMaxConnector }

func (c minMaxConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c minMaxConn) Close() error                        { return nil }
func (c minMaxConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

func (c minMaxConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "INFORMATION_SCHEMA") {
		return &fakeRows{
			cols: []string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH"},
			data: [][]driver.Value{{"bigint", nil}},
		}, nil
	}
	return typedRows{
		fakeRows: &fakeRows{cols: []string{"min", "max"}, data: [][]driver.Value{{c.min, c.max}}},
		dbType:   c.dbType,
	}, nil
}

type typedRows struct {
	*fakeRows
	dbType string
}

func (r typedRows) ColumnTypeDatabaseTypeName(int) string { return r.dbType }

// An unsigned key reaches the minMax query as uint64, as int64, or as its
// decimal text above math.MaxInt64, depending on the driver and the protocol.
// Every bound must be uint64. A signed key keeps int64 bounds.
func TestPartitionsBoundsFollowTheColumnType(t *testing.T) {
	text := func(u uint64) []byte { return []byte(strconv.FormatUint(u, 10)) }
	cases := []struct {
		name     string
		dbType   string
		min, max driver.Value
		want     []any // the three interior boundaries of four partitions
	}{
		{"uint64", "UNSIGNED BIGINT", uint64(0), uint64(99),
			[]any{uint64(25), uint64(50), uint64(75)}},
		{"int64", "UNSIGNED BIGINT", int64(0), int64(99),
			[]any{uint64(25), uint64(50), uint64(75)}},
		{"int64 min, []byte max", "UNSIGNED BIGINT", int64(0), text(math.MaxUint64),
			[]any{uint64(1) << 62, uint64(1) << 63, uint64(3) << 62}},
		{"[]byte", "UNSIGNED BIGINT", text(1 << 63), text(1<<63 + 99),
			[]any{uint64(1<<63 + 25), uint64(1<<63 + 50), uint64(1<<63 + 75)}},
		{"signed", "BIGINT", int64(-100), int64(99),
			[]any{int64(-50), int64(0), int64(50)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := sql.OpenDB(minMaxConnector{dbType: tc.dbType, min: tc.min, max: tc.max})
			defer func() { _ = db.Close() }()
			c := &Chunker{db: db, schema: "s", table: "t", pk: []string{"id"}}
			ranges, err := c.Partitions(context.Background(), 4)
			if err != nil {
				t.Fatalf("Partitions: %v", err)
			}
			if len(ranges) != 4 {
				t.Fatalf("got %d ranges, want 4", len(ranges))
			}
			for i, want := range tc.want {
				if got := ranges[i].High[0]; got != want {
					t.Errorf("boundary %d = %v (%T), want %v (%T)", i, got, got, want, want)
				}
			}
		})
	}
}
