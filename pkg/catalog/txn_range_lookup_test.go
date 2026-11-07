package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Range, LIKE-prefix and primary-key range lookups inside a transaction
// added every key the transaction had written to their candidates (index
// and table trees learn its rows only at COMMIT), so a transaction that
// ran one such lookup per INSERT was quadratic: 8,000 INSERTs each
// followed by `WHERE ts >= ? AND ts <= ?` took 21 s. They now add the
// transaction's rows in the range only, from the sorted keys of the
// pending index overlay (pendingIndexRangeRows, pendingTreeRangeKeys).
func TestTransactionRangeLookupsSeeOwnRowsInRange(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t)
	exec := func(sql string) {
		t.Helper()
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	exec("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, v INT)")
	exec("CREATE INDEX t_s ON t (s)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO t VALUES ")
	for i := 0; i < 400; i++ { // committed rows: ids 0..399, s k0000..k0399
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, 'k%04d', %d)", i, i, i)
	}
	exec(sb.String())

	cat.BeginTransaction(1)
	defer cat.RollbackTransaction()
	for i := 1000; i < 1300; i++ { // pending rows: ids 1000..1299, s p1000..p1299
		exec(fmt.Sprintf("INSERT INTO t VALUES (%d, 'p%04d', %d)", i, i, i))
	}
	exec("UPDATE t SET s = 'k0100x' WHERE id = 1200")   // pending row moves into k0100..k0101
	exec("UPDATE t SET s = 'zzz' WHERE id = 101")       // committed row moves out of it
	exec("DELETE FROM t WHERE id = 100")                // committed row deleted
	exec("DELETE FROM t WHERE id = 1001")               // pending row deleted
	exec("UPDATE t SET s = 'p1100' WHERE id = 1000")    // two rows share a value
	exec("INSERT INTO t VALUES (1500, 'k0100a', 1500)") // pending row in the k range
	exec("INSERT INTO t VALUES (-5, 'neg', -5)")        // negative key: sorts before 0
	if n := len(cat.getCurrentTxn().pendingWrites); n < 300 {
		t.Fatalf("%d buffered writes: the transaction is not buffering", n)
	}

	selectIDs := func(where string) string {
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
		return len(keys)
	}
	for _, c := range []struct {
		where, want string
		maxKeys     int
	}{
		{"s >= 'k0100' AND s <= 'k0101'", "1200,1500", 6},
		{"s BETWEEN 'k0100' AND 'k0101'", "1200,1500", 6},
		{"s LIKE 'k0100%'", "1200,1500", 5},
		{"s LIKE 'p110%'", "1000,1100,1101,1102,1103,1104,1105,1106,1107,1108,1109", 12},
		{"s > 'p1297'", "101,1298,1299", 4},
		{"s < 'k0002'", "0,1", 3},
		{"id BETWEEN 1000 AND 1003", "1000,1002,1003", 4},
		{"id >= 1298", "1298,1299,1500", 4},
		{"id <= 1", "-5,0,1", 3},
		{"id BETWEEN 99 AND 102", "99,101,102", 4},
	} {
		got := selectIDs(c.where)
		if scan := selectIDs("(" + c.where + ") OR 1 = 0"); got != scan || got != c.want {
			t.Errorf("WHERE %s: ids %q, table scan %q, want %q", c.where, got, scan, c.want)
		}
		if n := candidates(c.where); n > c.maxKeys {
			t.Errorf("WHERE %s: %d candidate keys, want at most %d (not every written key)", c.where, n, c.maxKeys)
		}
	}

	// ROLLBACK TO SAVEPOINT truncates the buffered writes; the sorted keys
	// must forget the rows written after the savepoint.
	if err := cat.Savepoint("sp"); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO t VALUES (2000, 'q2000', 2000)")
	if got := selectIDs("s LIKE 'q%'"); got != "2000" {
		t.Errorf("before rollback: ids %q", got)
	}
	if err := cat.RollbackToSavepoint("sp"); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO t VALUES (2001, 'q2001', 2001)")
	if got := selectIDs("s LIKE 'q%'"); got != "2001" {
		t.Errorf("after rollback: s LIKE 'q%%' ids %q, want 2001", got)
	}
	if got := selectIDs("id >= 2000"); got != "2001" {
		t.Errorf("after rollback: id >= 2000 ids %q, want 2001", got)
	}
}
