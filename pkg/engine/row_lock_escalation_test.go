package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A transaction writing more rows of a table than the escalation
// threshold locks the table whole instead of keeping a lock per row
// (catalog_row_lock_escalation.go): its lock entries stop growing, another
// transaction's write to any row of the table waits for it (and times
// out), its own writes still wait for a row another transaction locked
// first, a cycle through the table lock is a deadlock, and everything is
// released at COMMIT.
func TestRowLockEscalation(t *testing.T) {
	defer catalog.SetRowLockEscalation(50)()
	db := openRowLockDB(t)
	ctx := context.Background()
	var sb strings.Builder
	sb.WriteString("INSERT INTO acct VALUES ")
	for i := 3; i <= 400; i++ {
		if i > 3 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, 0)", i)
	}
	if _, err := db.Exec(ctx, sb.String()); err != nil {
		t.Fatal(err)
	}
	w1, w2 := newTxWorker(t), newTxWorker(t)
	var tx1, tx2 *Tx
	if err := <-w2.run(func() (err error) {
		if tx2, err = db.Begin(ctx); err != nil {
			return err
		}
		_, err = tx2.Exec(ctx, "UPDATE acct SET v = 2 WHERE id = 400")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-w1.run(func() (err error) {
		if tx1, err = db.Begin(ctx); err != nil {
			return err
		}
		_, err = tx1.Exec(ctx, "UPDATE acct SET v = 1 WHERE id <= 300")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// 300 rows written: 50 row locks, the table, and tx2's row.
	if n := db.catalog.RowLocksHeld(); n > 52 {
		t.Fatalf("%d row lock entries held, want at most 52 after escalation", n)
	}

	db.catalog.SetRowLockWaitTimeout(200 * time.Millisecond)
	if _, err := db.Exec(ctx, "UPDATE acct SET v = 9 WHERE id = 350"); !errors.Is(err, catalog.ErrLockWaitTimeout) {
		t.Fatalf("write to a row tx1 never touched: %v, want ErrLockWaitTimeout (the table is locked)", err)
	}
	db.catalog.SetRowLockWaitTimeout(0)

	done := w1.run(func() error {
		_, err := tx1.Exec(ctx, "UPDATE acct SET v = 1 WHERE id = 400")
		return err
	})
	if !stillBlocked(done) {
		t.Fatal("tx1 did not wait for the row tx2 locked before the escalation")
	}
	err := <-w2.run(func() error {
		_, err := tx2.Exec(ctx, "UPDATE acct SET v = 2 WHERE id = 399")
		return err
	})
	if !errors.Is(err, catalog.ErrDeadlock) {
		t.Fatalf("tx2 waiting for tx1's table while tx1 waits for tx2: %v, want ErrDeadlock", err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatalf("tx1 after the victim's rollback: %v", err)
	}
	<-w2.run(func() error { return tx2.Rollback() })
	if err := <-w1.run(func() error { return tx1.Commit() }); err != nil {
		t.Fatal(err)
	}
	if n := db.catalog.RowLocksHeld(); n != 0 {
		t.Fatalf("%d row lock entries left after COMMIT", n)
	}
	if _, err := db.Exec(ctx, "UPDATE acct SET v = 9 WHERE id = 350"); err != nil {
		t.Fatalf("write after COMMIT: %v", err)
	}
	if a, b, c := rowValue(t, db, 300), rowValue(t, db, 400), rowValue(t, db, 350); a != 1 || b != 1 || c != 9 {
		t.Fatalf("rows 300, 400, 350 = %d, %d, %d; want 1, 1, 9", a, b, c)
	}
}
