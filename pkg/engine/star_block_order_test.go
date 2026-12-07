package engine

import (
	"context"
	"testing"
	"time"
)

// The block-order check (#74, star_qualifiers.go) decides from
// definitions alone: an earlier block's 1054 and a later block's 1051 are
// returned without reading a table or evaluating an expression, and an
// unreferenced CTE is never bound or run.
func TestStarBlockOrderReadsNothing(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		`CREATE TABLE dw (id INT, v INT, w INT)`,
		`INSERT INTO dw VALUES (1, 10, 3), (2, 20, 1)`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	scans, joins := db.catalog.ScanCounts()
	start := time.Now()
	for _, tc := range []struct{ sql, want string }{
		{`SELECT d.nosuch FROM dw d UNION ALL SELECT y.* FROM dw e`, "Unknown column 'd.nosuch' in 'field list'"},
		{`SELECT d.id FROM dw d WHERE d.nosuch=1 UNION SELECT y.* FROM dw e`, "Unknown column 'd.nosuch' in 'where clause'"},
		{`SELECT y.* FROM (SELECT d.nosuch FROM dw d) e`, "Unknown column 'd.nosuch' in 'field list'"},
		{`SELECT * FROM (SELECT d.nosuch FROM dw d) a, (SELECT y.* FROM dw e) b`, "Unknown column 'd.nosuch' in 'field list'"},
		{`WITH c AS (SELECT y.* FROM dw e) SELECT d.nosuch FROM dw d`, "Unknown column 'd.nosuch' in 'field list'"},
		// A sleeping branch or derived table before the bad star is not run.
		{`SELECT d.id, SLEEP(1) FROM dw d UNION ALL SELECT y.*, 1 FROM dw e`, "Unknown table 'y'"},
		{`SELECT * FROM (SELECT d.id, SLEEP(1) AS s FROM dw d) a, (SELECT y.* FROM dw e) b`, "Unknown table 'y'"},
		{`SELECT d.id, SLEEP(1) FROM dw d UNION ALL SELECT d.nosuch, 1 FROM dw d UNION ALL SELECT y.*, 1 FROM dw e`, "Unknown column 'd.nosuch' in 'field list'"},
	} {
		rows, err := db.Query(ctx, tc.sql)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error, want %s", tc.sql, tc.want)
			continue
		}
		if err.Error() != tc.want {
			t.Errorf("%s: %v, want %s", tc.sql, err, tc.want)
		}
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Errorf("the failing statements took %v: a SLEEP ran", d)
	}
	if s, j := db.catalog.ScanCounts(); s != scans || j != joins {
		t.Errorf("the failing statements read rows: Select_scan %d -> %d, Select_full_join %d -> %d", scans, s, joins, j)
	}
	// An unreferenced bad CTE neither fails nor runs: only dw is read.
	rows, err := db.Query(ctx, `WITH c AS (SELECT y.*, SLEEP(1) FROM dw e) SELECT d.id FROM dw d ORDER BY d.id`)
	if err != nil {
		t.Fatalf("unused bad CTE: %v", err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	_ = rows.Close()
	if n != 2 {
		t.Errorf("unused bad CTE returned %d rows, want 2", n)
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Errorf("the unused CTE ran: %v", d)
	}
	// Control: the counter moves when a statement reads the table.
	if s, _ := db.catalog.ScanCounts(); s == scans {
		t.Errorf("SELECT counted no scan: the check above proves nothing")
	}
}
