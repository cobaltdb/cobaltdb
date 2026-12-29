package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestResultBinaryFlag pins MySQL 8.4's BINARY flag on result columns:
// computed numbers and temporal values carry it, as do temporal table
// columns, while numeric table columns, hybrid-typed temporal results
// (MAX, IFNULL, ...) and numbers read back from a temporary table
// (DISTINCT, grouping without an index, windows) do not.
func TestResultBinaryFlag(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	for _, s := range []string{
		"CREATE TABLE bf (id INT PRIMARY KEY, i INT, y YEAR, dt DATETIME)",
		"INSERT INTO bf VALUES (1, 1, 2001, '2024-01-01 00:00:00')",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		q      string
		binary bool
	}{
		{"SELECT i FROM bf", false},
		{"SELECT dt FROM bf", true},
		{"SELECT y FROM bf", false},
		{"SELECT i + 1 FROM bf", true},
		{"SELECT MAX(i) FROM bf", true},
		{"SELECT MAX(y) FROM bf", true},
		{"SELECT IFNULL(i, 0) FROM bf", true},
		{"SELECT COUNT(*) FROM bf", true},
		{"SELECT 1.5e0 FROM bf", true},
		{"SELECT CAST(dt AS DATE) FROM bf", true},
		{"SELECT MAX(dt) FROM bf", false},
		{"SELECT IFNULL(dt, dt) FROM bf", false},
		{"SELECT x.v FROM (SELECT i + 1 v FROM bf) x", true},
		{"SELECT x.i FROM (SELECT i FROM bf) x", false},
		{"SELECT x.m FROM (SELECT MAX(dt) m FROM bf) x", true},
		{"SELECT DISTINCT i + 1 FROM bf", false},
		{"SELECT COUNT(*) FROM bf GROUP BY i", false},
		{"SELECT COUNT(*) FROM bf GROUP BY id", true},
		{"SELECT COUNT(*) OVER () FROM bf", false},
		{"SELECT SUM(i) OVER () + 1 FROM bf", false},
		{"SELECT MAX(dt) OVER () FROM bf", true},
		{"SELECT i FROM bf GROUP BY i WITH ROLLUP", true},
	} {
		rows, err := edb.Query(t.Context(), c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		cl := &MySQLClient{database: "d"}
		defs := cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
		rows.Close()
		if got := defs[0].flags&mysqlColumnFlagBinary != 0; got != c.binary {
			t.Errorf("%s: BINARY %v (flags %#x), want %v", c.q, got, defs[0].flags, c.binary)
		}
	}
}
