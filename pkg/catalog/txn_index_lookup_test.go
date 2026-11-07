package catalog

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Inside a transaction that had written to a table, every index lookup's
// candidates included every key the transaction wrote (index trees learn
// its rows only at COMMIT), so each statement cost O(rows written): 20,000
// `UPDATE ... WHERE id = ?` in one transaction took 139 s, and lookups by
// a secondary or UNIQUE index or `id IN (...)` 1.6 ms each at 5,000. Point
// lookups now name only their rows: the primary key, or the index plus the
// transaction's own rows for the value (pendingIndexRows).
func TestTransactionIndexLookupsSeeOwnRowsOnly(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t) // buffered writes, as the engine runs them
	for _, sql := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, s TEXT, u TEXT, a INT, b INT NOT NULL)",
		"CREATE INDEX t_s ON t (s)",
		"CREATE UNIQUE INDEX t_u ON t (u)",
		"CREATE UNIQUE INDEX t_ab ON t (a, b)",
		"INSERT INTO t VALUES (1, 'old', 'u1', 1, 1), (2, 'keep', 'u2', 2, 2)",
	} {
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	cat.BeginTransaction(1)
	defer cat.RollbackTransaction()
	if ts := cat.getCurrentTxn(); ts == nil {
		t.Fatal("no transaction")
	}
	exec := func(sql string) {
		t.Helper()
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	for i := 10; i < 200; i++ {
		exec(fmt.Sprintf("INSERT INTO t VALUES (%d, 'bulk', 'u%d', %d, %d)", i, i, i, i))
	}
	exec("INSERT INTO t VALUES (3, 'new', 'u3', 3, 3)")
	exec("UPDATE t SET s = 'new', u = 'moved', a = 9 WHERE id = 1") // into 'new', out of 'old'
	exec("DELETE FROM t WHERE id = 2")
	exec("UPDATE t SET s = 'gone' WHERE id = 3")
	exec("UPDATE t SET s = 'new' WHERE id = 3") // two writes of one row
	if n := len(cat.getCurrentTxn().pendingWrites); n < 190 {
		t.Fatalf("%d buffered writes: the transaction is not buffering", n)
	}

	ids := func(where string) string {
		t.Helper()
		parsed, err := query.Parse("SELECT id FROM t WHERE " + where + " ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		_, rows, err := cat.Select(parsed.(*query.SelectStmt), nil)
		if err != nil {
			t.Fatal(where, err)
		}
		var out []string
		for _, r := range rows {
			out = append(out, fmt.Sprint(r[0]))
		}
		return strings.Join(out, ",")
	}
	candidates := func(where string) int {
		t.Helper()
		parsed, err := query.Parse("SELECT id FROM t WHERE " + where)
		if err != nil {
			t.Fatal(err)
		}
		keys, ok, err := cat.useIndexForQueryWithArgs("t", parsed.(*query.SelectStmt).Where, nil)
		if err != nil || !ok {
			t.Fatalf("%s: no index lookup (%v)", where, err)
		}
		if !sort.StringsAreSorted(keys) {
			t.Errorf("%s: candidates not in table order", where)
		}
		return len(keys)
	}
	for _, c := range []struct {
		where, want string
		maxKeys     int
	}{
		{"id = 1", "1", 1},
		{"id = 2", "", 1},
		{"id IN (1, 3)", "1,3", 2},
		{"s = 'new'", "1,3", 2},
		{"s = 'old'", "", 1},
		{"s = 'gone'", "", 1},
		{"s = 'keep'", "", 1},
		{"u = 'moved'", "1", 1},
		{"u = 'u1'", "", 1},
		{"u = 'u150'", "150", 1},
		{"u IN ('u3', 'u2', 'u77')", "3,77", 3},
		{"a = 9", "1", 1},
		{"a = 3 OR s = 'old'", "3", 2},
	} {
		if got := ids(c.where); got != c.want {
			t.Errorf("WHERE %s: ids %q, want %q", c.where, got, c.want)
		}
		if n := candidates(c.where); n > c.maxKeys {
			t.Errorf("WHERE %s: %d candidate keys, want at most %d (not every written key)", c.where, n, c.maxKeys)
		}
	}
	// ROLLBACK TO SAVEPOINT truncates the buffered writes; rows written
	// after it reuse their positions and must still be found.
	if err := cat.Savepoint("sp"); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO t VALUES (500, 'sp', 'u500', 500, 500)")
	if got := ids("s = 'sp'"); got != "500" {
		t.Errorf("before rollback: s = 'sp' ids %q", got)
	}
	if err := cat.RollbackToSavepoint("sp"); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO t VALUES (501, 'after', 'u501', 501, 501)")
	if got := ids("s = 'sp'"); got != "" {
		t.Errorf("after rollback: s = 'sp' ids %q, want none", got)
	}
	if got := ids("s = 'after'"); got != "501" {
		t.Errorf("row written after the rollback: s = 'after' ids %q, want 501", got)
	}
	if got := ids("u = 'u501'"); got != "501" {
		t.Errorf("row written after the rollback: u = 'u501' ids %q, want 501", got)
	}
	// A primary-key range adds the transaction's keys in the range
	// (TestTransactionRangeLookupsSeeOwnRowsInRange).
	if got := ids("id >= 150 AND id < 152"); got != "150,151" {
		t.Errorf("range: ids %q", got)
	}
}
