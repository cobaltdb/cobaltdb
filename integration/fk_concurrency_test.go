package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Concurrent transactions could leave a child row without its parent:
// each checked the other side against committed rows only. A transaction
// inserting a child of a parent another transaction deletes now fails at
// COMMIT with a conflict, whichever commits first.
func TestForeignKeysHoldUnderConcurrentTransactions(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "fk.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE orders (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE items (id INT AUTO_INCREMENT PRIMARY KEY, order_id INT NOT NULL, FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE)")
	mustExec(t, db, ctx, "CREATE TABLE r_items (id INT AUTO_INCREMENT PRIMARY KEY, order_id INT NOT NULL, FOREIGN KEY (order_id) REFERENCES orders(id))")
	mustExec(t, db, ctx, "INSERT INTO orders VALUES (1), (2), (3), (4)")
	other := func(sql string) error {
		done := make(chan error)
		go func() { _, e := db.Exec(ctx, sql); done <- e }()
		return <-done
	}
	orphans := func(child string) string {
		return rowsToStr(t, db, ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s i WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.id = i.order_id)", child))
	}
	for i, child := range []string{"items", "r_items"} {
		// The child's transaction commits after the parent's delete.
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (order_id) VALUES (%d)", child, 1+i)); err != nil {
			t.Fatal(err)
		}
		if err := other(fmt.Sprintf("DELETE FROM orders WHERE id = %d", 1+i)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err == nil || !strings.Contains(err.Error(), "conflict") {
			t.Errorf("%s: child COMMIT after the parent's delete: %v, want a conflict", child, err)
		}
		// The parent's delete commits after the child's insert.
		tx, err = db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM orders WHERE id = %d", 3+i)); err != nil {
			t.Fatal(err)
		}
		if err := other(fmt.Sprintf("INSERT INTO %s (order_id) VALUES (%d)", child, 3+i)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err == nil || !strings.Contains(err.Error(), "conflict") {
			t.Errorf("%s: parent DELETE committed over a new child: %v, want a conflict", child, err)
		}
		if got := orphans(child); got != "0" {
			t.Errorf("%s: %s rows without their parent", child, got)
		}
	}
	// Retried, the delete cascades (or is refused) as usual.
	mustExec(t, db, ctx, "DELETE FROM orders WHERE id = 3")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM items WHERE order_id = 3"); got != "0" {
		t.Errorf("cascade after the retry left %s children", got)
	}
	if _, err := db.Exec(ctx, "DELETE FROM orders WHERE id = 4"); err == nil {
		t.Error("RESTRICT delete with a child succeeded")
	}
}
