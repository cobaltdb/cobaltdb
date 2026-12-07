package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SQL PREPARE binds a SELECT's names without running it (#61): the LIMIT 0
// probe is used only where it reads and materializes nothing, and PREPARE
// scans no table.
func TestPreparedSelectProbeOnlyOverBaseTables(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		`CREATE TABLE pa (id INT, v INT)`,
		`CREATE TABLE pb (id INT, x TEXT)`,
		`INSERT INTO pa VALUES (1, 10), (2, 20)`,
		`INSERT INTO pb VALUES (1, 'a b c'), (2, 'd e f')`,
		`CREATE VIEW pv AS SELECT id, v FROM pa`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, tc := range []struct {
		sql   string
		probe bool
	}{
		{`SELECT id, v FROM pa WHERE id = ?`, true},
		{`SELECT a.id, b.x FROM pa a JOIN pb b ON a.id = b.id ORDER BY a.v`, true},
		{`SELECT id, SUM(v) OVER (PARTITION BY id) FROM pa`, true},
		{`SELECT id FROM pv`, false},
		{`SELECT id FROM (SELECT id FROM pa) d`, false},
		{`WITH c AS (SELECT id FROM pa) SELECT id FROM c`, false},
		{`SELECT id FROM pa WHERE id IN (SELECT id FROM pb)`, false},
		{`SELECT (SELECT MAX(v) FROM pa) FROM pb`, false},
		{`SELECT id FROM pa WHERE EXISTS (SELECT 1 FROM pb)`, false},
		{`SELECT id FROM pb WHERE MATCH (x) AGAINST ('abc')`, false},
		{`SELECT @r := id FROM pa`, false},
		{`SELECT id FROM pa FOR UPDATE`, false},
		{`SELECT 1`, false},
		{`SELECT table_name FROM information_schema.tables`, false},
	} {
		stmt, err := query.Parse(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		sel, ok := stmt.(*query.SelectStmt)
		if !ok {
			continue // a WITH query is not a plain SELECT: no probe
		}
		probe, err := db.catalog.CheckPreparedSelect(sel)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if probe != tc.probe {
			t.Errorf("%s: probe = %v, want %v", tc.sql, probe, tc.probe)
		}
	}
	// PREPARE reads no row: no full scan or full join is counted.
	scans, joins := db.catalog.ScanCounts()
	for _, q := range []string{
		`PREPARE s1 FROM 'SELECT id, v FROM pa'`,
		`PREPARE s2 FROM 'SELECT a.id FROM pa a JOIN pb b ON a.v = b.id'`,
		`PREPARE s3 FROM 'SELECT id FROM pv'`,
		`PREPARE s4 FROM 'SELECT id FROM pa WHERE id IN (SELECT id FROM pb)'`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if s, j := db.catalog.ScanCounts(); s != scans || j != joins {
		t.Errorf("PREPARE scanned: Select_scan %d -> %d, Select_full_join %d -> %d", scans, s, joins, j)
	}
	// No expression is evaluated on a row: a WHERE that fails on every row
	// and a SLEEP per row leave PREPARE alone, and fail or wait at EXECUTE.
	start := time.Now()
	for _, q := range []string{
		`PREPARE e1 FROM 'SELECT id FROM pa WHERE CAST(CONCAT(''x'', v) AS JSON) IS NOT NULL'`,
		`PREPARE e2 FROM 'SELECT id, SLEEP(1) FROM pa'`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Errorf("PREPARE took %v: SLEEP ran on a row", d)
	}
	if s, j := db.catalog.ScanCounts(); s != scans || j != joins {
		t.Errorf("PREPARE scanned: Select_scan %d -> %d, Select_full_join %d -> %d", scans, s, joins, j)
	}
	if rows, err := db.Query(ctx, `EXECUTE e1`); err == nil {
		_ = rows.Close()
		t.Errorf("EXECUTE e1 succeeded: the WHERE was not evaluated per row")
	} else if !strings.Contains(err.Error(), "Invalid JSON") {
		t.Errorf("EXECUTE e1: %v, want Invalid JSON text", err)
	}
	// Control: the counter moves when a statement reads the table.
	rows, err := db.Query(ctx, `SELECT id, v FROM pa`)
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if s, _ := db.catalog.ScanCounts(); s == scans {
		t.Errorf("SELECT counted no scan: the PREPARE check proves nothing")
	}
}

// A DDL between PREPARE's classification and its probe (the catalog lock
// is released in between) that replaces the base table by a view: the
// catalog refuses the bound probe before resolving the view, PREPARE
// classifies again (a view: schema-only checks, no probe) and no table
// is read.
func TestPreparedSelectProbeRefusedAfterSourceChange(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		`CREATE TABLE pz (id INT, v INT)`,
		`CREATE TABLE pbig (id INT, v INT)`,
		`INSERT INTO pbig VALUES (1, 1), (2, 2), (3, 3)`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	swapped := 0
	prepareProbeHook = func() {
		if swapped > 0 {
			return
		}
		swapped++
		for _, q := range []string{`DROP TABLE pz`, `CREATE VIEW pz AS SELECT id, v FROM pbig WHERE v > 0`} {
			if _, err := db.Exec(ctx, q); err != nil {
				t.Errorf("%s: %v", q, err)
			}
		}
	}
	t.Cleanup(func() { prepareProbeHook = nil })
	scans, joins := db.catalog.ScanCounts()
	refusedBefore := prepareProbeRefusals(t, db, func() {
		if _, err := db.Exec(ctx, `PREPARE s FROM 'SELECT id, v FROM pz'`); err != nil {
			t.Fatalf("PREPARE after the swap: %v", err)
		}
	})
	if swapped != 1 {
		t.Fatalf("hook ran %d times, want 1", swapped)
	}
	if !refusedBefore {
		t.Errorf("the catalog did not refuse the probe whose source became a view")
	}
	if s, j := db.catalog.ScanCounts(); s != scans || j != joins {
		t.Errorf("PREPARE read the view's table: Select_scan %d -> %d, Select_full_join %d -> %d", scans, s, joins, j)
	}
	rows, err := db.Query(ctx, `EXECUTE s`)
	if err != nil {
		t.Fatalf("EXECUTE s: %v", err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	_ = rows.Close()
	if n != 3 {
		t.Errorf("EXECUTE s returned %d rows, want 3 (the view's)", n)
	}
	// The guard itself: a bound probe of a view is refused, a probe of a
	// base table with LIMIT 0 runs, the same statement without LIMIT 0 is
	// refused.
	sel := func(sql string) *query.SelectStmt {
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return stmt.(*query.SelectStmt)
	}
	release := db.catalog.BindPrepareProbe()
	_, err = db.executeSelect(ctx, sel(`SELECT id FROM pz LIMIT 0`), nil)
	if !errors.Is(err, catalog.ErrPrepareProbeSourceChanged) {
		t.Errorf("bound probe of a view: %v, want ErrPrepareProbeSourceChanged", err)
	}
	if _, err = db.executeSelect(ctx, sel(`SELECT id FROM pbig LIMIT 0`), nil); err != nil {
		t.Errorf("bound probe of a base table: %v", err)
	}
	_, err = db.executeSelect(ctx, sel(`SELECT id FROM pbig`), nil)
	if !errors.Is(err, catalog.ErrPrepareProbeSourceChanged) {
		t.Errorf("bound probe without LIMIT 0: %v, want ErrPrepareProbeSourceChanged", err)
	}
	release()
	if rows, err := db.executeSelect(ctx, sel(`SELECT id FROM pz`), nil); err != nil {
		t.Errorf("unbound SELECT of the view: %v", err)
	} else {
		_ = rows.Close()
	}
}

// prepareProbeRefusals runs f and reports whether a bound probe was
// refused meanwhile.
func prepareProbeRefusals(t *testing.T, db *DB, f func()) bool {
	t.Helper()
	before := catalog.PrepareProbeRefusals()
	f()
	return catalog.PrepareProbeRefusals() > before
}
