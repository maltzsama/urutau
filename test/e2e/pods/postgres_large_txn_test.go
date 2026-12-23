package pods

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maltzsama/urutau/internal/faultinject"
	"github.com/maltzsama/urutau/internal/source/postgres/replication"
	"github.com/maltzsama/urutau/position"
)

// largeTxnRows is one transaction's rows in the big table. With about 1 KiB a
// row it is well past the reader's record size (2000 rows) and past the
// worker's 32 MiB flush, so a table commits part of the transaction before
// the rest of it arrives.
const largeTxnRows = 80_000

// TestPostgresLargeTransactionSurvivesCrash is the Postgres half of a
// transaction that does not fit one commit (#926, #927). Every transaction
// spans two tables, the big one many records long. Each case kills a process
// after part of a transaction is durable and the rest is not, and then
// requires that:
//
//   - both sink tables equal the source, so no row of the transaction was
//     skipped as already covered by the part that committed;
//   - at no moment had the slot's confirmed_flush_lsn reached the transaction
//     while either table was still short of it, which would let the server
//     recycle WAL the pipeline still needs.
//
// The transaction is also larger than one worker's share of the in-flight
// budget once a restart has it sent again, so it must give that room back
// before it ends (#929).
func TestPostgresLargeTransactionSurvivesCrash(t *testing.T) {
	requirePods(t)

	cases := []struct {
		name    string
		workers int
		faults  []largeTxnFault
	}{
		{"direct", 1, []largeTxnFault{
			{name: "worker-before-second-commit", point: faultinject.WorkerCommitBefore, skip: 1},
			{name: "coordinator-after-first-commit", point: faultinject.CoordinatorAckBeforeRecord, coordinator: true},
			{name: "other-table-uncommitted", point: faultinject.WorkerCommitBefore, small: true, killCoordinator: true},
		}},
		{"staged", 2, []largeTxnFault{
			{name: "coordinator-after-first-cycle", point: faultinject.CoordinatorCycleCommittedBeforeRecord, coordinator: true},
			{name: "coordinator-before-second-cycle", point: faultinject.CoordinatorCycleBeforeCommit, coordinator: true, skip: 1},
			{name: "other-table-uncommitted", point: faultinject.WorkerStagedBeforeShip, small: true, killCoordinator: true},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source, trino := setupPodEnvPostgres(t)
			pipeline := "pod-pg-txn-" + tc.name
			slot := "urutau_pg_txn_" + tc.name
			seedPostgresOrders(t, source, 50)
			small := uniqueTarget("orders_txn")
			if _, err := source.Exec("CREATE TABLE " + small + " (LIKE orders INCLUDING ALL)"); err != nil {
				t.Fatalf("create %s: %v", small, err)
			}
			// Cleanups run last in, first out: the slot and the table go
			// after the pipeline that uses them.
			t.Cleanup(func() {
				if _, err := source.Exec("DROP TABLE IF EXISTS " + small); err != nil {
					t.Logf("drop %s: %v", small, err)
				}
			})
			t.Cleanup(func() { dropPostgresSlot(t, source, slot) })
			if _, err := source.Exec("INSERT INTO " + small + " (id, v) VALUES (0, 'seed')"); err != nil {
				t.Fatalf("seed %s: %v", small, err)
			}

			bigTarget, smallTarget := uniqueTarget("pg_txn_big"), uniqueTarget("pg_txn_small")
			applyPipeline(t, testNS, pipeline, buildCR(pipeline, testNS, raceImage(), "pod-e2e-source", "pod-e2e-catalog", "",
				[]tableSpec{
					{Source: "public.orders", Target: "raw." + bigTarget, PrimaryKey: []string{"id"}, Workers: tc.workers},
					{Source: "public." + small, Target: "raw." + smallTarget, PrimaryKey: []string{"id"}, Workers: tc.workers},
				},
				crOptions{SourceKind: "postgres", SlotName: slot}))
			waitPodsByPrefix(t, testNS, pipeline+"-coordinator-", 1, 5*time.Minute)
			settle := func(timeout time.Duration) {
				t.Helper()
				waitSettledTables(t, source, trino, "orders", bigTarget, timeout)
				waitSettledTables(t, source, trino, small, smallTarget, timeout)
			}
			settle(5 * time.Minute)

			targets := []string{bigTarget, smallTarget}
			for i, f := range tc.faults {
				t.Run(f.name, func(t *testing.T) {
					target := bigTarget
					if f.small {
						target = smallTarget
					}
					coord := waitPodsByPrefix(t, testNS, pipeline+"-coordinator-", 1, 8*time.Minute)[0]
					pod := coord
					if !f.coordinator {
						pod = largeTxnWorker(t, pipeline, target, tc.workers)
					}
					reportPostgresBoundaryOnFailure(t, source, trino, pipeline, slot, f.point, target)

					before := podRestarts(t, testNS, pod)
					logs := followLogs(t, testNS, pod)
					armFaultAfter(t, testNS, pod, f.point, "raw."+target, f.skip)
					watch := watchSlotBehindSinks(t, source, trino, slot, targets)

					writeLargeTxn(t, source, small, i+1)
					line := waitFaultFired(t, testNS, pod, logs, f.point, before, 6*time.Minute)
					t.Logf("fired: %s", strings.TrimSpace(line))
					if f.killCoordinator {
						// Its memory held the rows the dead worker owed:
						// they now have to come from the slot again.
						deletePod(t, testNS, coord)
					}

					settle(10 * time.Minute)
					watch.finish(t, sinkLSN(t, trino, bigTarget))
				})
			}

			// Holding the slot must not become holding it forever: with only
			// one table written, the slot still advances.
			t.Run("idle-table-does-not-hold-the-slot", func(t *testing.T) {
				// A row the last transaction left in place.
				alive := len(tc.faults)*1_000_000 + largeTxnRows - 1
				start := confirmedLSN(t, source, slot)
				deadline := time.Now().Add(3 * time.Minute)
				for n := 0; ; n++ {
					if _, err := source.Exec("UPDATE orders SET v = $1 WHERE id = $2", fmt.Sprintf("idle%d", n), alive); err != nil {
						t.Fatalf("update: %v", err)
					}
					if now := confirmedLSN(t, source, slot); now.Compare(start) > 0 {
						t.Logf("slot advanced %s -> %s with %s idle", start, now, small)
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("slot %s stayed at %s for 3m while only orders was written", slot, start)
					}
					time.Sleep(2 * time.Second)
				}
			})
			settle(5 * time.Minute)
			assertNoRaces(t, testNS, pipeline+"-")
		})
	}
}

// largeTxnFault is one kill: where, in which process, and on which table.
type largeTxnFault struct {
	name        string
	point       faultinject.Point
	coordinator bool // the point runs in the coordinator; otherwise a worker
	small       bool // the point is armed for the small table
	skip        int  // hits to let through before firing
	// killCoordinator also kills the coordinator once the point fired.
	killCoordinator bool
}

// writeLargeTxn commits one transaction over both tables: small-table rows,
// largeTxnRows big-table rows, an update and a delete of rows the previous
// transaction left, and more small-table rows. The small table gets enough of
// them at both ends for each of its partitions to have some.
func writeLargeTxn(t *testing.T, db *sql.DB, small string, n int) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	lo := n * 1_000_000
	for _, q := range []string{
		fmt.Sprintf("INSERT INTO %s (id, v) SELECT g, 'first' FROM generate_series(%d, %d) g", small, lo, lo+31),
		fmt.Sprintf(`INSERT INTO orders (id, v, amount)
			SELECT g, repeat(md5(g::text), 32), g FROM generate_series(%d, %d) g`, lo, lo+largeTxnRows-1),
		fmt.Sprintf("DELETE FROM orders WHERE id BETWEEN %d AND %d", lo-1_000_000, lo-1_000_000+largeTxnRows/2),
		fmt.Sprintf("UPDATE orders SET v = 'upd%d' WHERE id BETWEEN %d AND %d", n, lo, lo+99),
		fmt.Sprintf("INSERT INTO %s (id, v) SELECT g, 'last' FROM generate_series(%d, %d) g", small, lo+32, lo+63),
		fmt.Sprintf("UPDATE %s SET v = 'txn%d' WHERE id = 0", small, n),
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatalf("large transaction %d: %v", n, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit large transaction %d: %v", n, err)
	}
}

// largeTxnWorker returns the first worker Pod of target's StatefulSet.
func largeTxnWorker(t *testing.T, pipeline, target string, workers int) string {
	t.Helper()
	want := strings.ReplaceAll(target, "_", "-")
	for _, sts := range workerSTSs(t, testNS, pipeline) {
		if strings.Contains(sts, want) {
			return waitPodsByPrefix(t, testNS, sts+"-", workers, 8*time.Minute)[0]
		}
	}
	t.Fatalf("pipeline %s has no worker StatefulSet for %s", pipeline, target)
	return ""
}

// armFaultAfter is armFault with the first skip hits let through.
func armFaultAfter(t *testing.T, ns, pod string, point faultinject.Point, table string, skip int) {
	t.Helper()
	body := fmt.Sprintf("point=%s\ntable=%s\nskip=%d\n", point, table, skip)
	kubectlStdin(t, body, "-n", ns, "exec", "-i", pod, "--", "sh", "-c", "cat > "+faultinject.DefaultFile)
}

func confirmedLSN(t *testing.T, source *sql.DB, slot string) *position.LSN {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lsn, err := replication.ConfirmedLSN(ctx, source, slot)
	if err != nil {
		t.Fatalf("read slot %s confirmed_flush_lsn: %v", slot, err)
	}
	return lsn
}

// slotWatch samples the slot against every sink table while a case runs. A
// check after recovery alone would miss a slot that ran ahead and was caught
// up with.
type slotWatch struct {
	stop    context.CancelFunc
	done    chan struct{}
	once    sync.Once
	targets []string
	samples []slotSample
	broken  string // a sink position that does not parse
}

// slotSample is the slot and one table's committed position, read after it.
type slotSample struct {
	slot, sink *position.LSN
	target     string
}

// watchSlotBehindSinks starts the sampler. The slot is read before the sinks:
// a committed position only grows, so a slot found past one was past it.
func watchSlotBehindSinks(t *testing.T, source, trino *sql.DB, slot string, targets []string) *slotWatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &slotWatch{stop: cancel, done: make(chan struct{}), targets: targets}
	go func() {
		defer close(w.done)
		for ctx.Err() == nil {
			w.sample(ctx, source, trino, slot, targets)
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(w.end)
	return w
}

func (w *slotWatch) sample(ctx context.Context, source, trino *sql.DB, slot string, targets []string) {
	confirmed, err := replication.ConfirmedLSN(ctx, source, slot)
	if err != nil {
		return // transient, or the watch is ending; finish requires samples
	}
	for _, target := range targets {
		raw, err := committedPosition(ctx, trino, target)
		if err != nil || raw == "" {
			return
		}
		sink, err := position.ParseLSN(raw)
		if err != nil {
			w.broken = fmt.Sprintf("%s: position %q does not parse: %v", target, raw, err)
			return
		}
		w.samples = append(w.samples, slotSample{slot: confirmed, sink: sink, target: target})
	}
}

func (w *slotWatch) end() {
	w.once.Do(func() {
		w.stop()
		<-w.done
	})
}

// finish stops the sampler and fails the test when the slot had reached txn,
// the case's transaction, while a table was still short of it. A slot past a
// table's position but short of txn is right: the WAL between the two holds
// nothing of the table.
func (w *slotWatch) finish(t *testing.T, txn *position.LSN) {
	t.Helper()
	w.end()
	if w.broken != "" {
		t.Fatal(w.broken)
	}
	if len(w.samples) == 0 {
		t.Fatal("the slot was never compared with the sinks")
	}
	short := map[string]int{} // per table, samples from before it had txn
	for _, s := range w.samples {
		if s.sink.Compare(txn) >= 0 {
			continue
		}
		short[s.target]++
		if s.slot.Compare(txn) >= 0 {
			t.Fatalf("slot at %s covers the transaction at %s, %s is committed only at %s", s.slot, txn, s.target, s.sink)
		}
	}
	for _, target := range w.targets {
		if short[target] == 0 {
			t.Fatalf("none of the %d samples was taken before %s had the transaction: the slot was not checked against it", len(w.samples), target)
		}
	}
	t.Logf("slot stayed short of the transaction at %s; samples from before each table had it: %v, of %d", txn, short, len(w.samples))
}

// sinkLSN is the position target is committed at.
func sinkLSN(t *testing.T, trino *sql.DB, target string) *position.LSN {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	raw, err := committedPosition(ctx, trino, target)
	if err != nil {
		t.Fatalf("read %s's position: %v", target, err)
	}
	lsn, err := position.ParseLSN(raw)
	if err != nil {
		t.Fatalf("%s's position %q: %v", target, raw, err)
	}
	return lsn
}
