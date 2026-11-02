package engine

import (
	"context"
	"testing"
)

// A MySQL COM_STMT_PREPARE learns a query's columns by running it with
// LIMIT 0 and NULL parameters. An aggregate ignored the LIMIT and, with no
// usable index for NULL bounds, copied the whole table: sysbench's
// connections preparing SELECT SUM(k) ... BETWEEN ? AND ? took the server
// from 1.8 to 5.3 GB.
func TestPrepareProbeDoesNotReadTheTable(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE s (id INTEGER PRIMARY KEY, k INTEGER, c TEXT)",
		"INSERT INTO s VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, s_id INTEGER, v INTEGER)",
		"INSERT INTO u VALUES (1, 1, 5), (2, 2, 6)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{
		"SELECT SUM(k) FROM s WHERE id BETWEEN ? AND ?",
		"SELECT COUNT(*), MAX(k) FROM s WHERE k > ?",
		"SELECT c, COUNT(*) FROM s WHERE id > ? GROUP BY c",
		"SELECT DISTINCT c FROM s WHERE id BETWEEN ? AND ? ORDER BY c",
		"SELECT s.k, u.v FROM s JOIN u ON u.s_id = s.id WHERE s.id > ? AND u.v < ?",
		"SELECT s.c, SUM(u.v) FROM s LEFT JOIN u ON u.s_id = s.id WHERE s.id > ? AND s.k < ? GROUP BY s.c",
	} {
		scans, joins := db.catalog.ScanCounts()
		rows, err := db.PrepareColumns(ctx, q, 2)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		cols := rows.Columns()
		n := 0
		for rows.Next() {
			n++
		}
		rows.Close()
		if after, afterJoins := db.catalog.ScanCounts(); after != scans || afterJoins != joins {
			t.Errorf("%s: the prepare probe scanned a table", q)
		}
		if n != 0 || len(cols) == 0 {
			t.Errorf("%s: probe returned %d rows, columns %v", q, n, cols)
		}
	}
	// The statements themselves still read the rows.
	if got := queryOne(t, db, ctx, "SELECT SUM(k) FROM s WHERE k > 0 LIMIT 5"); got != "60" {
		t.Fatalf("SUM = %s", got)
	}
	if got := queryOne(t, db, ctx, "SELECT COUNT(*) FROM s WHERE k > 0 LIMIT 0"); got != "" {
		t.Fatalf("LIMIT 0 returned %q", got)
	}
	if got := queryOne(t, db, ctx, "SELECT s.c, u.v FROM s LEFT JOIN u ON u.s_id = s.id WHERE s.id > 1 ORDER BY s.c"); got != "b,6;c,<nil>" {
		t.Fatalf("join = %q", got)
	}
	if got := queryOne(t, db, ctx, "SELECT COUNT(*) FROM s JOIN u ON u.s_id = s.id WHERE s.id > 5"); got != "0" {
		t.Fatalf("empty join count = %q", got)
	}
}
