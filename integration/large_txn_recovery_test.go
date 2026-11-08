package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// WAL recovery buffers a transaction's records until its commit record and
// refused more than 100,000 of them as a corrupt log, so a database that
// crashed after committing a transaction of more rows could not be opened
// at all ("pending WAL recovery record count exceeds maximum 100000").
// Zabbix's installer loads its data.sql (~286,000 rows) in one transaction,
// and killing the server afterwards lost the whole database.
func TestCrashAfterLargeTransactionRecovers(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 120,000 rows")
	}
	const rows = 120_000
	path := filepath.Join(t.TempDir(), "big.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE big (id INT PRIMARY KEY, v VARCHAR(20))")
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	vals := make([]string, 0, 1000)
	for i := range rows {
		vals = append(vals, fmt.Sprintf("(%d, 'row %d')", i, i))
		if len(vals) == cap(vals) {
			if _, err := tx.Exec(ctx, "INSERT INTO big VALUES "+strings.Join(vals, ", ")); err != nil {
				t.Fatal(err)
			}
			vals = vals[:0]
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "INSERT INTO big VALUES (-1, 'after')")

	crashed, err := engine.Open(copyForCrash(t, path), nil)
	if err != nil {
		t.Fatalf("reopen after a crash: %v", err)
	}
	defer crashed.Close()
	var n, after int64
	r, err := crashed.Query(ctx, "SELECT COUNT(*), SUM(id = -1) FROM big")
	if err != nil {
		t.Fatal(err)
	}
	for r.Next() {
		if err := r.Scan(&n, &after); err != nil {
			t.Fatal(err)
		}
	}
	r.Close()
	if n != rows+1 || after != 1 {
		t.Errorf("after the crash: %d rows (%d after the transaction), want %d (1)", n, after, rows+1)
	}
}
