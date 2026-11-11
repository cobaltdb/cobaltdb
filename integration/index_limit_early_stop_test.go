package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestIndexLookupLimitStopsEarly pins the results of LIMIT over an index
// lookup, which now stops reading candidate rows once it has enough (it
// read and decoded every row of the looked-up value): plain LIMIT and
// OFFSET keep key order, and aggregates, grouping, HAVING, DISTINCT,
// ORDER BY and SQL_CALC_FOUND_ROWS still see every matching row.
func TestIndexLookupLimitStopsEarly(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(10), v INT, KEY (s))")
	for i := 1; i <= 40; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO t VALUES (%d, 'k%d', %d)", i, i%4, i%7))
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limit", "SELECT id FROM t WHERE s = 'k1' LIMIT 3", "1;5;9"},
		{"offset", "SELECT id FROM t WHERE s = 'k1' LIMIT 2 OFFSET 2", "9;13"},
		{"extra condition", "SELECT id FROM t WHERE s = 'k1' AND v > 3 LIMIT 2", "5;13"},
		{"count", "SELECT COUNT(*) FROM t WHERE s = 'k1' LIMIT 1", "10"},
		{"group", "SELECT v, COUNT(*) FROM t WHERE s = 'k1' GROUP BY v ORDER BY v LIMIT 2", "0|1;1|2"},
		{"having", "SELECT s FROM t WHERE s = 'k1' GROUP BY s HAVING COUNT(*) = 10 LIMIT 1", "k1"},
		{"distinct", "SELECT DISTINCT v FROM t WHERE s = 'k1' ORDER BY v LIMIT 3", "0;1;2"},
		{"order by", "SELECT id FROM t WHERE s = 'k1' ORDER BY id DESC LIMIT 2", "37;33"},
		{"max", "SELECT MAX(id) FROM t WHERE s = 'k1' LIMIT 1", "37"},
	})
	rows, err := db.Query(ctx, "SELECT SQL_CALC_FOUND_ROWS id FROM t WHERE s = 'k1' LIMIT 2")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"found rows", "SELECT FOUND_ROWS()", "10"},
	})
}
