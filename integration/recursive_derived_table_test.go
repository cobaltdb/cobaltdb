package integration

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestRecursiveCTEInDerivedTable pins MySQL 8.4's results for WITH
// RECURSIVE as a derived table's body (FROM (WITH RECURSIVE t AS (...)
// SELECT ...) x), which failed to parse: in FROM and JOIN, with a derived
// column list, under IN (SELECT ...), as an INSERT ... SELECT source and in
// a view that survives a reopen. An inner CTE shadows an outer CTE of the
// same name, and its name is not a table the statement reads.
func TestRecursiveCTEInDerivedTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rec.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	tree := `(WITH RECURSIVE t AS (SELECT id, 0 d FROM cat WHERE parent IS NULL UNION ALL SELECT c.id, t.d+1 FROM cat c JOIN t ON c.parent=t.id) SELECT * FROM t)`
	mustExec(t, db, ctx, "CREATE TABLE cat (id INT PRIMARY KEY, parent INT, name VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO cat VALUES (1, NULL, 'root'), (2, 1, 'a'), (3, 1, 'b'), (4, 2, 'a1'), (5, 4, 'a1x'), (6, 3, 'b1')")
	cases := []struct{ q, want string }{
		{"SELECT MAX(d) FROM " + tree + " z", "3"},
		{"SELECT z.d, cat.name FROM cat JOIN " + tree + " z ON z.id = cat.id ORDER BY z.d, cat.id", "0|root;1|a;1|b;2|a1;2|b1;3|a1x"},
		{"SELECT * FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 3) SELECT x, x * x sq FROM n) AS q (a, b) ORDER BY a DESC", "3|9;2|4;1|1"},
		{"WITH t AS (SELECT 100 v) SELECT t.v, z.v FROM t, (WITH RECURSIVE t(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM t WHERE v < 3) SELECT v FROM t) z ORDER BY z.v", "100|1;100|2;100|3"},
		{"SELECT id FROM cat WHERE id IN (SELECT id FROM (WITH RECURSIVE t AS (SELECT id FROM cat WHERE id = 2 UNION ALL SELECT c.id FROM cat c JOIN t ON c.parent = t.id) SELECT id FROM t) s) ORDER BY id", "2;4;5"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO cat (id, parent, name) SELECT x + 10, NULL, CONCAT('n', x) FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 3) SELECT x FROM n) g")
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(name ORDER BY id) FROM cat WHERE id > 10"); got != "n1,n2,n3" {
		t.Errorf("INSERT ... SELECT from a recursive derived table: %s", got)
	}
	mustExec(t, db, ctx, "CREATE VIEW vdepth AS SELECT * FROM "+tree+" z")
	const depths = "1|0;2|1;3|1;4|2;5|3;6|2;11|0;12|0;13|0"
	if got := rowsToStr(t, db, ctx, "SELECT id, d FROM vdepth ORDER BY id"); got != depths {
		t.Errorf("view = %s", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, "SELECT id, d FROM vdepth ORDER BY id"); got != depths {
		t.Errorf("view after reopen = %s", got)
	}

	stmt, err := query.Parse("SELECT * FROM " + tree + " z")
	if err != nil {
		t.Fatal(err)
	}
	read := query.TablesReadBy(stmt)
	sort.Strings(read)
	if strings.Join(read, ",") != "cat" {
		t.Errorf("TablesReadBy = %v, want [cat]", read)
	}
}
