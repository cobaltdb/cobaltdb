package integration

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// openMemAndDisk returns the two storage shapes whose write paths differ:
// :memory: applies autocommit writes directly, while a disk database (WAL on)
// wraps each autocommit statement in an implicit transaction.
func openMemAndDisk(t *testing.T) map[string]*engine.DB {
	t.Helper()
	mem, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open memory: %v", err)
	}
	disk, err := engine.Open(filepath.Join(t.TempDir(), "u.db"), nil)
	if err != nil {
		_ = mem.Close()
		t.Fatalf("open disk: %v", err)
	}
	t.Cleanup(func() {
		_ = mem.Close()
		_ = disk.Close()
	})
	return map[string]*engine.DB{"memory": mem, "disk": disk}
}

// txnWorker pins a transaction to one goroutine (the catalog tracks the active
// transaction per goroutine) and runs the statements sent to it in order.
type txnWorker struct {
	ops chan func() error
	res chan error
}

func newTxnWorker(t *testing.T) *txnWorker {
	w := &txnWorker{ops: make(chan func() error), res: make(chan error)}
	go func() {
		for op := range w.ops {
			w.res <- op()
		}
	}()
	t.Cleanup(func() { close(w.ops) })
	return w
}

func (w *txnWorker) do(op func() error) error {
	w.ops <- op
	return <-w.res
}

// TestUniqueHeldAcrossConcurrentTransactions interleaves two explicit
// transactions that each insert the same unique value. The second waits
// for the first's lock on the value and fails at its INSERT once the
// first commits; COMMIT validation (the original fix) stays as backstop.
//
// Regression: the UNIQUE check ran only at statement time against committed
// data plus the transaction's own writes, and commit re-validated only the
// primary key — so both commits succeeded and the duplicate landed, for a
// UNIQUE column and for a UNIQUE index alike, on memory and disk databases.
func TestUniqueHeldAcrossConcurrentTransactions(t *testing.T) {
	schemas := map[string][]string{
		"unique_column": {`CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)`},
		"unique_index": {
			`CREATE TABLE u (id INT PRIMARY KEY, email TEXT)`,
			`CREATE UNIQUE INDEX idx_u_email ON u(email)`,
		},
	}
	for schemaName, ddl := range schemas {
		for storage, db := range openMemAndDisk(t) {
			t.Run(schemaName+"/"+storage, func(t *testing.T) {
				ctx := context.Background()
				for _, stmt := range ddl {
					mustExec(t, db, ctx, stmt)
				}

				a, b := newTxnWorker(t), newTxnWorker(t)
				var txA, txB *engine.Tx
				if err := a.do(func() (err error) { txA, err = db.Begin(ctx); return }); err != nil {
					t.Fatalf("begin A: %v", err)
				}
				if err := b.do(func() (err error) { txB, err = db.Begin(ctx); return }); err != nil {
					t.Fatalf("begin B: %v", err)
				}
				if err := a.do(func() error { _, err := txA.Exec(ctx, `INSERT INTO u VALUES (1, 'x@y')`); return err }); err != nil {
					t.Fatalf("insert A: %v", err)
				}
				// B's INSERT of the same value waits for A's lock (as in
				// InnoDB) and, once A commits, fails at the statement.
				insertB := make(chan error, 1)
				go func() {
					insertB <- b.do(func() error { _, err := txB.Exec(ctx, `INSERT INTO u VALUES (2, 'x@y')`); return err })
				}()
				select {
				case err := <-insertB:
					t.Fatalf("insert B did not wait for A's uncommitted value: %v", err)
				case <-time.After(150 * time.Millisecond):
				}
				if err := a.do(txA.Commit); err != nil {
					t.Fatalf("commit A: %v", err)
				}
				if err := <-insertB; err == nil || !strings.Contains(err.Error(), "UNIQUE") {
					t.Errorf("insert B after A committed: %v, want a UNIQUE error", err)
				}
				if err := b.do(txB.Rollback); err != nil {
					t.Fatalf("rollback B: %v", err)
				}

				var stored int
				if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM u WHERE email = 'x@y'`).Scan(&stored); err != nil {
					t.Fatalf("count: %v", err)
				}
				if stored != 1 {
					t.Errorf("rows with the unique value = %d, want 1", stored)
				}
				mustExec(t, db, ctx, `DROP TABLE u`)
			})
		}
	}
}

// TestUniqueConstraintUnderConcurrencyOnDisk is the disk-database twin of
// TestUniqueConstraintUnderConcurrency.
//
// Regression: on a disk database every autocommit statement runs as an
// implicit transaction, which skipped the autocommit serialization that the
// :memory: test pins — all 16 racers' inserts were accepted and stored.
func TestUniqueConstraintUnderConcurrencyOnDisk(t *testing.T) {
	db := openMemAndDisk(t)["disk"]
	ctx := context.Background()
	mustExec(t, db, ctx, `CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)`)

	const workers = 16
	var accepted int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			if _, err := db.Exec(ctx, `INSERT INTO u VALUES (?, 'dup@example.com')`, w); err == nil {
				atomic.AddInt64(&accepted, 1)
			}
		}(w)
	}
	wg.Wait()

	var stored int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM u WHERE email = 'dup@example.com'`).Scan(&stored); err != nil {
		t.Fatalf("count: %v", err)
	}
	if accepted != 1 || stored != 1 {
		t.Errorf("UNIQUE violated under concurrency on disk: %d inserts accepted, %d rows stored (want 1/1)", accepted, stored)
	}
}

// TestNoLostUpdatesMixingAutocommitAndTransactions runs autocommit and
// explicit-transaction incrementers against the same counter at once.
//
// Regression: on :memory: the autocommit path wrote directly under
// autocommitWriteMu while explicit commits validated and applied under
// separate commit shards, so an autocommit read-modify-write could land
// between a commit's validation and its apply and be overwritten — ~25% of
// successful increments were lost.
func TestNoLostUpdatesMixingAutocommitAndTransactions(t *testing.T) {
	for storage, db := range openMemAndDisk(t) {
		t.Run(storage, func(t *testing.T) {
			ctx := context.Background()
			mustExec(t, db, ctx, `CREATE TABLE ctr (id INT PRIMARY KEY, n INT)`)
			mustExec(t, db, ctx, `INSERT INTO ctr VALUES (1, 0)`)

			const perMode, incs = 4, 50
			var succeeded int64
			var wg sync.WaitGroup
			for _, mode := range []counterMode{modeAutocommit, modeExplicit} {
				for w := 0; w < perMode; w++ {
					wg.Add(1)
					go func(mode counterMode) {
						defer wg.Done()
						for i := 0; i < incs; i++ {
							for attempt := 0; attempt < 500; attempt++ {
								if incrementOnce(ctx, db, mode) == nil {
									atomic.AddInt64(&succeeded, 1)
									break
								}
							}
						}
					}(mode)
				}
			}
			wg.Wait()

			var final int64
			if err := db.QueryRow(ctx, `SELECT n FROM ctr WHERE id = 1`).Scan(&final); err != nil {
				t.Fatalf("read counter: %v", err)
			}
			if final != succeeded {
				t.Errorf("counter = %d but %d increments reported success: %d lost", final, succeeded, succeeded-final)
			}
			mustExec(t, db, ctx, `DROP TABLE ctr`)
		})
	}
}
