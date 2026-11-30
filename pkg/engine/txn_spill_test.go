package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A transaction whose buffered writes pass the spill threshold moves them
// to disk (catalog_pending_spill.go): inside it, point reads, scans, index
// lookups, unique checks, UPDATE/DELETE of spilled rows, a failed
// statement and a savepoint rollback into the spilled writes all see what
// the transaction wrote; COMMIT applies it; a rolled-back spilled
// transaction leaves nothing; and the committed data survives a reopen.
func TestTransactionSpillsBufferedWrites(t *testing.T) {
	defer catalog.SetPendingSpillBytes(64 << 10)()
	path := filepath.Join(t.TempDir(), "spill.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	exec := func(q string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	one := func(q string, args ...interface{}) string {
		t.Helper()
		rows, err := db.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var parts []string
		cols := rows.Columns()
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts = append(parts, fmt.Sprint(vals...))
		}
		return strings.Join(parts, ";")
	}
	exec("CREATE TABLE sp (id INT PRIMARY KEY, g INT, u VARCHAR(20), v VARCHAR(100), KEY sg (g), UNIQUE KEY su (u))")
	exec("INSERT INTO sp VALUES (0, 0, 'u0', 'committed')")

	before := catalog.SpillCount()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txExec := func(q string, args ...interface{}) error {
		_, err := tx.Exec(ctx, q, args...)
		return err
	}
	txOne := func(q string) string {
		t.Helper()
		rows, err := tx.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var parts []string
		cols := rows.Columns()
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts = append(parts, fmt.Sprint(vals...))
		}
		return strings.Join(parts, ";")
	}
	for i := 1; i <= 3000; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO sp VALUES ")
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, 'u%d', '%s')", j, j%10, j, strings.Repeat("x", 60))
		}
		if err := txExec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if catalog.SpillCount() == before {
		t.Fatal("the transaction did not spill")
	}
	// The spilled writes live in a scratch file next to the database file,
	// which does not grow; the file goes with the transaction.
	scratch := func() int {
		m, _ := filepath.Glob(path + ".spill-*")
		return len(m)
	}
	if scratch() != 1 {
		t.Fatalf("%d scratch files during the spilled transaction, want 1", scratch())
	}
	checks := []struct{ q, want string }{
		{"SELECT COUNT(*) FROM sp", "3001"},
		{"SELECT v FROM sp WHERE id = 17", strings.Repeat("x", 60)},
		{"SELECT COUNT(*) FROM sp WHERE g = 3", "300"},
		{"SELECT id FROM sp WHERE u = 'u2999'", "2999"},
		{"SELECT MIN(id), MAX(id) FROM sp WHERE id BETWEEN 100 AND 200", "100 200"},
	}
	for _, c := range checks {
		if got := txOne(c.q); got != c.want {
			t.Fatalf("in the transaction, %s = %q, want %q", c.q, got, c.want)
		}
	}
	// A duplicate of a spilled unique value fails; the statement leaves no row.
	if err := txExec("INSERT INTO sp VALUES (5000, 1, 'u42', 'dup')"); err == nil {
		t.Fatal("a duplicate of a spilled unique value was accepted")
	}
	if err := txExec("UPDATE sp SET v = 'changed', g = 99 WHERE id <= 50"); err != nil {
		t.Fatal(err)
	}
	if err := txExec("DELETE FROM sp WHERE id BETWEEN 2900 AND 2999"); err != nil {
		t.Fatal(err)
	}
	if err := txExec("SAVEPOINT s1"); err != nil {
		t.Fatal(err)
	}
	for i := 3001; i <= 4000; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO sp VALUES ")
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, 7, 'w%d', '%s')", j, j, strings.Repeat("y", 60))
		}
		if err := txExec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if err := txExec("DELETE FROM sp WHERE id < 10"); err != nil {
		t.Fatal(err)
	}
	if err := txExec("ROLLBACK TO SAVEPOINT s1"); err != nil {
		t.Fatal(err)
	}
	checks = []struct{ q, want string }{
		{"SELECT COUNT(*) FROM sp", "2901"},
		{"SELECT COUNT(*) FROM sp WHERE g = 99", "51"}, // ids 0..50
		{"SELECT COUNT(*) FROM sp WHERE g = 7", "285"}, // 300, less 10 deleted and 5 set to 99
		{"SELECT v FROM sp WHERE id = 5", "changed"},
		{"SELECT COUNT(*) FROM sp WHERE u = 'u2950'", "0"},
	}
	for _, c := range checks {
		if got := txOne(c.q); got != c.want {
			t.Fatalf("after the savepoint rollback, %s = %q, want %q", c.q, got, c.want)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if scratch() != 0 {
		t.Fatal("the scratch file outlived COMMIT")
	}
	if got := one("SELECT COUNT(*), SUM(g = 99), SUM(g = 7) FROM sp"); got != "2901 51 285" {
		t.Fatalf("after COMMIT: %q", got)
	}
	if got := one("SELECT id FROM sp WHERE u = 'u1234'"); got != "1234" {
		t.Fatalf("unique index after COMMIT: %q", got)
	}

	// A spilled transaction rolled back leaves nothing.
	tx2, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 10000; i < 13000; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO sp VALUES ")
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, 1, 'r%d', '%s')", j, j, strings.Repeat("z", 60))
		}
		if _, err := tx2.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	if scratch() != 0 {
		t.Fatal("the scratch file outlived ROLLBACK")
	}
	if got := one("SELECT COUNT(*) FROM sp"); got != "2901" {
		t.Fatalf("after a rolled-back spilled transaction: %q", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// A scratch file a crash left behind is removed on open.
	if err := os.WriteFile(path+".spill-999999-1", []byte("left"), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if scratch() != 0 {
		t.Fatal("a scratch file left by a crash survived the open")
	}
	if got := one("SELECT COUNT(*), SUM(g = 99), MAX(id) FROM sp"); got != "2901 51 3000" {
		t.Fatalf("after reopening: %q", got)
	}
}
