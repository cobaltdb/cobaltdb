package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// (a, b) IN (SELECT x, y ...) failed to parse ("row value IN requires a
// list of rows"), so the common greatest-n-per-group query
// WHERE (dept, salary) IN (SELECT dept, MAX(salary) ... GROUP BY dept) did
// not run. Expected values are MySQL 8.4's.
func TestRowValueInSubquery(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ri (id INT PRIMARY KEY, name TEXT, did INT, sal INT)")
	mustExec(t, db, ctx, "INSERT INTO ri VALUES (1,'ann',1,9000),(2,'bob',1,7000),(3,'cid',2,5000),(4,'dan',2,5000),(5,'eve',NULL,3000)")
	const top = "SELECT did, MAX(sal) FROM ri GROUP BY did"
	for _, tc := range []struct{ sql, want string }{
		{"SELECT name FROM ri WHERE (did, sal) IN (" + top + ") ORDER BY name", "ann;cid;dan"},
		{"SELECT name FROM ri WHERE (did, sal) NOT IN (" + top + ") ORDER BY name", "bob"},
		// eve's did is NULL: unknown, not false.
		{"SELECT name, (did, sal) IN (" + top + ") FROM ri ORDER BY id", "ann|true;bob|false;cid|true;dan|true;eve|NULL"},
		{"SELECT name FROM ri a WHERE (a.did, a.sal) IN (SELECT b.did, b.sal FROM ri b WHERE b.id <> a.id) ORDER BY name", "cid;dan"},
		{"SELECT name FROM ri WHERE (did, sal) IN (SELECT did, sal FROM ri WHERE 1 = 0)", ""},
		{"SELECT COUNT(*) FROM ri WHERE (did, sal) NOT IN (SELECT did, sal FROM ri WHERE 1 = 0)", "5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT name FROM ri WHERE (did, sal) IN (SELECT did FROM ri)"); err == nil || !strings.Contains(err.Error(), "Operand should contain 2 column(s)") {
		t.Errorf("column count mismatch: %v", err)
	}

	// Placeholders inside the row and the subquery bind in order.
	rows, err := db.Query(ctx, "SELECT name FROM ri WHERE (did, ?) IN (SELECT did, sal FROM ri WHERE sal > ?) ORDER BY name", 9000, 8000)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, n)
	}
	rows.Close()
	if strings.Join(names, ",") != "ann,bob" {
		t.Errorf("with placeholders: %v, want [ann bob]", names)
	}

	// A view over it, and the hashed lookup of a large cached result.
	mustExec(t, db, ctx, "CREATE VIEW top_paid AS SELECT name FROM ri WHERE (did, sal) IN ("+top+")")
	if got := rowsToStr(t, db, ctx, "SELECT name FROM top_paid ORDER BY name"); got != "ann;cid;dan" {
		t.Errorf("view: %q", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE big (k INT PRIMARY KEY, g TEXT, v REAL)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO big VALUES ")
	for i := 0; i < 500; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, 'g%d', %d.5)", i, i%50, i)
	}
	mustExec(t, db, ctx, sb.String())
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM big WHERE (g, v) IN (SELECT g, MAX(v) FROM big GROUP BY g)"); got != "50" {
		t.Errorf("hashed lookup: %q, want 50", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM big WHERE (k, g) IN (SELECT k + 0.0, g FROM big WHERE k < 40)"); got != "40" {
		t.Errorf("numeric keys of mixed types: %q, want 40", got)
	}

	// The subquery's tables are read by the statement (privilege checks).
	stmt, err := query.Parse("SELECT 1 FROM ri WHERE (did, sal) IN (SELECT a, b FROM secret)")
	if err != nil {
		t.Fatal(err)
	}
	if tables := strings.Join(query.TablesReadBy(stmt), ","); !strings.Contains(tables, "secret") {
		t.Errorf("tables read: %s, want secret among them", tables)
	}
}
