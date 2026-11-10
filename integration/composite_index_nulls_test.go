package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A non-unique composite index holds rows with NULL values in its columns,
// as MySQL's do, so a lookup on its leading columns uses it: Invoice
// Ninja's documents (documentable_id, documentable_type, deleted_at) key
// was never used (deleted_at is NULL for live rows) and each lookup read
// all 7,700 rows (30 ms instead of 0.4 ms). Rows keep their entries
// through updates to and from NULL and survive a reopen.
func TestCompositeIndexHoldsNullRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "n.db")
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, oid INT NOT NULL, otype VARCHAR(50) NOT NULL, deleted_at DATETIME NULL, KEY dk (oid, otype, deleted_at))")
	for i := 1; i <= 300; i++ {
		del := "NULL"
		if i%3 == 0 {
			del = "'2024-01-01 00:00:00'"
		}
		mustExec(t, db, ctx, "INSERT INTO d VALUES ("+itoa(i)+", "+itoa(i%10)+", 'Invoice', "+del+")")
	}
	q := "SELECT COUNT(*) FROM d WHERE oid IN (4) AND otype = 'Invoice' AND deleted_at IS NULL"
	scans := func() int64 { return db.StatusVariables()["Select_scan"] }
	s0 := scans()
	if got := rowsToStr(t, db, ctx, q); got != "20" {
		t.Errorf("%s = %s, want 20", q, got)
	}
	if s := scans() - s0; s != 0 {
		t.Errorf("Select_scan +%d, want the index used", s)
	}
	mustExec(t, db, ctx, "UPDATE d SET deleted_at = NULL WHERE id = 24")
	mustExec(t, db, ctx, "UPDATE d SET deleted_at = '2025-01-01 00:00:00' WHERE id = 4")
	mustExec(t, db, ctx, "DELETE FROM d WHERE id = 14")
	if got := rowsToStr(t, db, ctx, q); got != "19" {
		t.Errorf("after updates %s = %s, want 19", q, got)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE d"); got != "cobaltdb.d|check|status|OK" {
		t.Errorf("CHECK TABLE d = %s", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := rowsToStr(t, db, ctx, q); got != "19" {
		t.Errorf("after reopen %s = %s, want 19", q, got)
	}
}

func itoa(i int) string {
	const digits = "0123456789"
	if i == 0 {
		return "0"
	}
	s := ""
	for ; i > 0; i /= 10 {
		s = string(digits[i%10]) + s
	}
	return s
}
