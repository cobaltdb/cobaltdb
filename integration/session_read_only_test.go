package integration

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// A session's transaction access mode follows MySQL 8.4: SET SESSION
// TRANSACTION READ ONLY and SET transaction_read_only = 1 refuse writes
// (1792) until undone, SET TRANSACTION READ ONLY applies until the next
// transaction ends (and is 1568 inside one), START TRANSACTION READ WRITE
// overrides the session, and temporary tables stay writable by DML
// (their CREATE/DROP is refused too). Both SET
// forms were accepted and ignored. Run on a disk database too, where every
// autocommit statement has an implicit transaction.
func TestSessionReadOnlyTransactions(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "ro.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := engine.WithSession(context.Background(), engine.NewSession())
		step := func(q string, wantReadOnly bool) {
			t.Helper()
			_, err := db.Exec(ctx, q)
			if ro := errors.Is(err, txn.ErrReadOnlyTxn); ro != wantReadOnly || (err != nil && !ro) {
				t.Errorf("%s %s: %v, want read-only refusal %v", path, q, err, wantReadOnly)
			}
		}
		step("CREATE TABLE ro (a INT)", false)
		step("CREATE TEMPORARY TABLE tt (x INT)", false)
		step("SET SESSION TRANSACTION READ ONLY", false)
		step("INSERT INTO ro VALUES (1)", true)
		step("CREATE TABLE ro2 (b INT)", true)
		step("START TRANSACTION", false)
		step("INSERT INTO ro VALUES (2)", true)
		step("COMMIT", false)
		step("START TRANSACTION READ WRITE", false)
		step("INSERT INTO ro VALUES (3)", false)
		step("COMMIT", false)
		step("CREATE TEMPORARY TABLE tt2 (x INT)", true) // temporary tables' DDL too
		step("DROP TEMPORARY TABLE tt", true)
		step("INSERT INTO tt VALUES (1)", false)
		step("START TRANSACTION", false)
		step("INSERT INTO tt VALUES (2)", false)
		step("COMMIT", false) // committed its temporary table writes
		step("SET SESSION TRANSACTION READ WRITE", false)
		step("INSERT INTO ro VALUES (4)", false)
		step("SET transaction_read_only = ON", false)
		step("UPDATE ro SET a = 0", true)
		step("SET transaction_read_only = OFF", false)
		step("SET TRANSACTION READ ONLY", false)
		step("INSERT INTO ro VALUES (5)", true)
		step("START TRANSACTION", false)
		step("INSERT INTO ro VALUES (6)", true)
		step("COMMIT", false)
		step("INSERT INTO ro VALUES (7)", false)
		step("START TRANSACTION", false)
		if _, err := db.Exec(ctx, "SET TRANSACTION READ ONLY"); err == nil || err.Error() != "Transaction characteristics can't be changed while a transaction is in progress" {
			t.Errorf("%s: SET TRANSACTION inside a transaction: %v", path, err)
		}
		step("COMMIT", false)
		rows, err := db.Query(ctx, "SELECT a FROM ro ORDER BY a")
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for rows.Next() {
			var a int
			if err := rows.Scan(&a); err != nil {
				t.Fatal(err)
			}
			got = append(got, a)
		}
		rows.Close()
		if len(got) != 3 || got[0] != 3 || got[1] != 4 || got[2] != 7 {
			t.Errorf("%s: rows %v, want [3 4 7]", path, got)
		}
		_ = db.Close()
	}
}
