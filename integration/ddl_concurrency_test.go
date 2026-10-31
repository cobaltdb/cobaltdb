package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An UPDATE changing a composite primary key inside a transaction
// read-locked the catalog a second time (bufferUpdateEntry) while its caller
// held the lock: with a DDL statement queued for the write lock in between,
// both waited forever and every later statement behind them.
func TestPrimaryKeyUpdatesDoNotDeadlockWithDDL(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "dd.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cpk (a INT, b INT, v INT, PRIMARY KEY (a, b))")
	mustExec(t, db, ctx, "CREATE TABLE other (id INT PRIMARY KEY, x INT)")
	for i := 0; i < 50; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO cpk VALUES (%d, 0, 0)", i))
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for n := 0; !stop.Load(); n++ {
				tx, err := db.Begin(ctx)
				if err != nil {
					continue
				}
				a := (w*13 + n) % 50
				if _, err := tx.Exec(ctx, fmt.Sprintf("UPDATE cpk SET b = b + 1 WHERE a = %d", a)); err != nil {
					_ = tx.Rollback()
					continue
				}
				_ = tx.Commit()
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			_, _ = db.Exec(ctx, fmt.Sprintf("CREATE INDEX oix%d ON other (x)", i))
			_, _ = db.Exec(ctx, fmt.Sprintf("DROP INDEX oix%d", i))
		}
	}()
	done := make(chan struct{})
	go func() {
		time.Sleep(3 * time.Second)
		stop.Store(true)
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("primary-key UPDATEs and DDL deadlocked")
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM cpk"); got != "50" {
		t.Errorf("rows: %s", got)
	}
}

// A transaction's buffered writes carry the index updates of the indexes
// that existed when they were buffered. An index created before its COMMIT
// was left without the transaction's rows (CHECK TABLE: entries missing and
// entries without a matching row). Such a COMMIT now fails with a conflict
// (retryable), and the index stays consistent.
func TestCommitAfterCreateIndexKeepsIndexConsistent(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "ci.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT)")
	mustExec(t, db, ctx, "INSERT INTO acct VALUES (1, 10), (2, 20)")

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE acct SET bal = 11 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	// Another connection (catalog transaction state is per goroutine).
	done := make(chan error)
	go func() {
		_, err := db.Exec(ctx, "CREATE INDEX ix_bal ON acct (bal)")
		done <- err
	}()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err == nil || !strings.Contains(err.Error(), "conflict") {
		t.Errorf("COMMIT after CREATE INDEX: %v, want a conflict", err)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE acct"); !strings.Contains(got, "OK") {
		t.Errorf("CHECK TABLE: %s", got)
	}
	// Autocommit statements retry and succeed; a transaction begun after
	// the index commits.
	mustExec(t, db, ctx, "UPDATE acct SET bal = 12 WHERE id = 1")
	tx, err = db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE acct SET bal = 21 WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM acct WHERE bal = 21"); got != "2" {
		t.Errorf("lookup through the index: %q", got)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE acct"); !strings.Contains(got, "OK") {
		t.Errorf("CHECK TABLE: %s", got)
	}
}

// Transfers in transactions while other goroutines create and drop indexes
// on the table, add and drop columns, rename tables and run ANALYZE: the
// total is conserved, every index matches its rows, and (under -race) no
// unsynchronized access (DROP COLUMN shifted a column slice ANALYZE was
// reading; the DDL guard read other transactions' pending writes; a
// lock-free scan read the catalog's tree map while DDL wrote it, a fatal
// concurrent map access).
func TestTransfersWithConcurrentDDL(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "tr.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	const n, start = 20, 1000
	mustExec(t, db, ctx, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL, note VARCHAR(20))")
	for i := 1; i <= n; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO acct VALUES (%d, %d, 'n')", i, start))
	}
	mustExec(t, db, ctx, "CREATE TABLE side (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "CREATE TABLE ren_a (id INT PRIMARY KEY)")
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := 0; !stop.Load(); k++ {
				x, y := 1+(w*7+k)%n, 1+(w*11+k*3)%n
				if x == y {
					continue
				}
				tx, err := db.Begin(ctx)
				if err != nil {
					continue
				}
				_, e1 := tx.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = bal - 1 WHERE id = %d", x))
				_, e2 := tx.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = bal + 1 WHERE id = %d", y))
				if e1 != nil || e2 != nil {
					_ = tx.Rollback()
					continue
				}
				_ = tx.Commit()
			}
		}(w)
	}
	ddl := func(stmts ...string) {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			_, _ = db.Exec(ctx, stmts[i%len(stmts)])
		}
	}
	wg.Add(3)
	go ddl("CREATE INDEX ix_bal ON acct (bal)", "DROP INDEX ix_bal ON acct", "ALTER TABLE acct ADD INDEX ix_note (note)", "ALTER TABLE acct DROP INDEX ix_note")
	go ddl("ALTER TABLE side ADD COLUMN extra INT", "ANALYZE TABLE side", "ALTER TABLE side DROP COLUMN extra", "ANALYZE TABLE acct")
	go ddl("RENAME TABLE ren_a TO ren_b", "RENAME TABLE ren_b TO ren_a", "DELETE FROM side WHERE id < 0", "INSERT INTO side VALUES (1, 1)")
	time.Sleep(3 * time.Second)
	stop.Store(true)
	wg.Wait()
	if got := rowsToStr(t, db, ctx, "SELECT SUM(bal), COUNT(*) FROM acct"); got != fmt.Sprintf("%d|%d", n*start, n) {
		t.Errorf("total: %s", got)
	}
	mustExec(t, db, ctx, "CREATE INDEX IF NOT EXISTS ix_final ON acct (bal)")
	if got := rowsToStr(t, db, ctx, "CHECK TABLE acct"); !strings.Contains(got, "OK") {
		t.Errorf("CHECK TABLE: %s", got)
	}
}

// A transaction buffered INSERT INTO t (id, c) VALUES (2, 'c2') in the
// layout (id, b, c); another connection dropped column b; the COMMIT stored
// the old-layout row, which read back as id=2, c=NULL: 'c2' was lost. A
// commit after a column-layout change of its table now fails with a
// conflict.
func TestCommitAfterDropColumnDoesNotShiftValues(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "dc.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, b TEXT, c TEXT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 'b1', 'c1')")
	for _, ddl := range []string{"ALTER TABLE t DROP COLUMN b", "ALTER TABLE t ADD COLUMN d TEXT FIRST", "ALTER TABLE t MODIFY c VARCHAR(10) FIRST"} {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO t (id, c) VALUES (2, 'c2')"); err != nil {
			t.Fatal(err)
		}
		done := make(chan error)
		go func() { _, e := db.Exec(ctx, ddl); done <- e }()
		if err := <-done; err != nil {
			t.Fatal(ddl, err)
		}
		err = tx.Commit()
		if err == nil {
			if got := rowsToStr(t, db, ctx, "SELECT c FROM t WHERE id = 2"); got != "c2" {
				t.Errorf("after %s the committed row reads c = %q, want c2", ddl, got)
			}
			mustExec(t, db, ctx, "DELETE FROM t WHERE id = 2")
		} else if !strings.Contains(err.Error(), "conflict") {
			t.Errorf("after %s: COMMIT %v, want success or a conflict", ddl, err)
		}
		if got := rowsToStr(t, db, ctx, "SELECT c FROM t WHERE id = 1"); got != "c1" {
			t.Errorf("after %s row 1 reads c = %q", ddl, got)
		}
	}
}

// A rollback (of a transaction, a savepoint or a failed statement) set the
// table's AUTO_INCREMENT counter back to its value before the statement.
// Other transactions had taken higher values meanwhile, so those were
// handed out again: concurrent inserts failed with duplicate primary keys.
// Values are no longer given back (MySQL leaves gaps too).
func TestAutoIncrementNotReusedAfterConcurrentRollbacks(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "ai.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ai (id INT AUTO_INCREMENT PRIMARY KEY, w INT)")
	var stop atomic.Bool
	var dups, inserted atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := 0; !stop.Load(); k++ {
				tx, err := db.Begin(ctx)
				if err != nil {
					continue
				}
				_, err = tx.Exec(ctx, fmt.Sprintf("INSERT INTO ai (w) VALUES (%d), (%d)", w, w))
				if err != nil {
					if strings.Contains(err.Error(), "uplicate") {
						dups.Add(1)
					}
					_ = tx.Rollback()
					continue
				}
				if k%2 == 0 {
					_ = tx.Rollback()
					continue
				}
				if err := tx.Commit(); err != nil {
					if strings.Contains(err.Error(), "uplicate") {
						dups.Add(1)
					}
					continue
				}
				inserted.Add(2)
			}
		}(w)
	}
	time.Sleep(2 * time.Second)
	stop.Store(true)
	wg.Wait()
	if dups.Load() > 0 {
		t.Errorf("%d inserts failed with a duplicate AUTO_INCREMENT key", dups.Load())
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) = COUNT(DISTINCT id) FROM ai"); got != "true" && got != "1" {
		t.Errorf("ids are not unique: %s", got)
	}
	t.Logf("%d rows inserted", inserted.Load())
}
