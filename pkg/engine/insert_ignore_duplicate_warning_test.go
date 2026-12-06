package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// INSERT IGNORE of a row duplicating a unique key affects no row and leaves
// MySQL's Warning 1062 "Duplicate entry 'v' for key 't.u'" (MySQL 8.4.13 and
// 8.0.46), also in a program that does not link pkg/protocol, whose
// condition formatter (SetConditionFormatter) gives other conditions their
// MySQL codes: this package's tests do not link it. The next statement
// clears the warning, and a plain INSERT of the duplicate still fails.
func TestInsertIgnoreDuplicateWarningWithoutProtocol(t *testing.T) {
	if conditionFormatter.Load() != nil {
		t.Fatal("a condition formatter is registered: the test must run without pkg/protocol")
	}
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "dup.db")
			}
			db, err := Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sess := NewSession()
			ctx := WithSession(context.Background(), sess)
			exec := func(q string) Result {
				t.Helper()
				r, err := db.Exec(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				return r
			}
			exec("CREATE TABLE t (id INT PRIMARY KEY, u VARCHAR(10) UNIQUE, a INT, b INT, UNIQUE KEY ab (a, b))")
			exec("INSERT INTO t VALUES (1, 'v', 1, 2)")
			for _, tc := range []struct{ q, msg string }{
				{"INSERT IGNORE INTO t VALUES (2, 'v', 5, 6)", "Duplicate entry 'v' for key 't.u'"},
				{"INSERT IGNORE INTO t VALUES (1, 'w', 7, 8)", "Duplicate entry '1' for key 't.PRIMARY'"},
				{"INSERT IGNORE INTO t VALUES (3, 'x', 1, 2)", "Duplicate entry '1-2' for key 't.ab'"},
			} {
				if r := exec(tc.q); r.RowsAffected != 0 {
					t.Errorf("%s: %d rows affected, want 0", tc.q, r.RowsAffected)
				}
				want := fmt.Sprint([]Diagnostic{{Level: "Warning", Code: 1062, Message: tc.msg, State: "23000"}})
				if got := sess.Diagnostics(); fmt.Sprint(got) != want || sess.WarningCount() != 1 {
					t.Errorf("%s: conditions %v (count %d), want %s", tc.q, got, sess.WarningCount(), want)
				}
			}
			// A successful statement without conditions clears them.
			exec("INSERT INTO t VALUES (4, 'y', 3, 4)")
			if got := sess.Diagnostics(); len(got) != 0 || sess.WarningCount() != 0 {
				t.Errorf("after a clean INSERT: %v (count %d), want none", got, sess.WarningCount())
			}
			// Without IGNORE the duplicate is still an error.
			_, err = db.Exec(ctx, "INSERT INTO t VALUES (5, 'v', 9, 9)")
			var dup *catalog.DuplicateKeyError
			if !errors.As(err, &dup) || dup.MySQLMessage() != "Duplicate entry 'v' for key 't.u'" {
				t.Errorf("plain duplicate INSERT: %v, want the duplicate key error", err)
			}
			rows, err := db.Query(ctx, "SELECT COUNT(*) FROM t")
			if err != nil {
				t.Fatal(err)
			}
			var n int64
			for rows.Next() {
				if err := rows.Scan(&n); err != nil {
					t.Fatal(err)
				}
			}
			_ = rows.Close()
			if n != 2 {
				t.Errorf("%d rows, want 2", n)
			}
		})
	}
}
