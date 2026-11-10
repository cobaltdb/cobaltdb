package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ORM-shaped queries read whole tables. Index selection only recognized
// bare column names, so `WHERE t.id = 5` (every ORM qualifies columns)
// scanned the table; a JOIN read both tables in full and hash-joined them
// whatever its WHERE (190 ms for a select_related by primary key on
// 100,000 rows); an uncorrelated `x IN (SELECT ...)` ran the subquery once
// per outer row (over 60 s on 100,000 rows). Select_scan and
// Select_full_join (MySQL's status counters, new) count the full reads;
// none of these queries may do one.
func TestOrmShapedQueriesUseIndexes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, name VARCHAR(20))")
	mustExec(t, db, ctx, "CREATE TABLE o (id INT PRIMARY KEY, cid INT, total INT, KEY kc (cid))")
	for i := 0; i < 4; i++ {
		var oc, cc strings.Builder
		for j := 0; j < 500; j++ {
			n := i*500 + j
			if j > 0 {
				oc.WriteString(",")
				cc.WriteString(",")
			}
			fmt.Fprintf(&oc, "(%d, %d, %d)", n, n%100, n%7)
			fmt.Fprintf(&cc, "(%d, 'n%d')", n, n)
		}
		mustExec(t, db, ctx, "INSERT INTO o VALUES "+oc.String())
		mustExec(t, db, ctx, "INSERT INTO c VALUES "+cc.String())
	}
	counts := func() (int64, int64) {
		v := db.StatusVariables()
		return v["Select_scan"], v["Select_full_join"]
	}
	check := func(db interface {
		Query(context.Context, string, ...interface{}) (*engine.Rows, error)
	}, q, want string, wantScans, wantFullJoins int64) {
		t.Helper()
		s0, j0 := counts()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var out []string
		cols := rows.Columns()
		for rows.Next() {
			v := make([]interface{}, len(cols))
			p := make([]interface{}, len(v))
			for i := range v {
				p[i] = &v[i]
			}
			if err := rows.Scan(p...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(v))
			for i, x := range v {
				parts[i] = fmt.Sprint(x)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		rows.Close()
		if got := strings.Join(out, ";"); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
		s1, j1 := counts()
		if s1-s0 != wantScans || j1-j0 != wantFullJoins {
			t.Errorf("%s: Select_scan +%d, Select_full_join +%d; want +%d, +%d", q, s1-s0, j1-j0, wantScans, wantFullJoins)
		}
	}
	// A query with no usable index is counted, once.
	check(db, "SELECT COUNT(*) FROM o WHERE total = 3", "286", 1, 0)
	check(db, "SELECT name FROM c WHERE c.id = 5", "n5", 0, 0)
	check(db, "SELECT x.name FROM c x WHERE x.id IN (5, 6) ORDER BY x.id", "n5;n6", 0, 0)
	check(db, "SELECT o.id, c.name FROM o JOIN c ON c.id = o.cid WHERE o.id = 177", "177|n77", 0, 0)
	check(db, "SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.cid WHERE o.id BETWEEN 100 AND 102 ORDER BY o.id", "100|n0;101|n1;102|n2", 0, 0)
	check(db, "SELECT c.name, COUNT(*) FROM c JOIN o ON o.cid = c.id WHERE c.id = 42 GROUP BY c.name", "n42|20", 0, 0)
	check(db, "SELECT COUNT(*) FROM o WHERE o.cid IN (SELECT id FROM c WHERE id < 3)", "60", 0, 0)
	check(db, "SELECT o.id FROM o WHERE o.id < 300 AND EXISTS (SELECT 1 FROM c WHERE c.id = o.cid AND c.id = 3) ORDER BY o.id", "3;103;203", 0, 0)
	// The WHERE narrows only the joined table (Django's
	// filter(customer__id=...), Rails' joins(:customer).where(...)): the
	// main table's rows are found through the joined rows' ON values.
	check(db, "SELECT COUNT(*) FROM o JOIN c ON c.id = o.cid WHERE c.id = 42", "20", 0, 0)
	check(db, "SELECT COUNT(*) FROM o INNER JOIN c ON o.cid = c.id WHERE c.id IN (1, 2) AND o.total = 3", "6", 0, 0)
	// An unqualified condition could name the main table's column: the
	// main table is still read in full.
	check(db, "SELECT COUNT(*) FROM o JOIN c ON c.id = o.cid WHERE name = 'n42'", "20", 1, 0)
	// An unqualified name only the joined table has is its column
	// (OpenEMR's translation lookup, `... JOIN lang_constants ON ... WHERE
	// lang_id = ? AND constant_name = ?`, read every definition).
	mustExec(t, db, ctx, "CREATE TABLE k (kid INT PRIMARY KEY, label VARCHAR(20), KEY kl (label))")
	mustExec(t, db, ctx, "INSERT INTO k VALUES (42, 'l42'), (43, 'l43')")
	check(db, "SELECT COUNT(*) FROM o JOIN k ON k.kid = o.cid WHERE label = 'l42' AND total = 3", "3", 0, 0)
	check(db, "SELECT COUNT(*) FROM o JOIN k ON k.kid = o.cid WHERE label = 'l42' OR total = 3", "23", 1, 0)
	// An uncorrelated subquery on an unindexed column runs once: one scan
	// for the outer table and one for the subquery.
	check(db, "SELECT COUNT(*) FROM o WHERE o.total IN (SELECT id FROM c WHERE name = 'n2')", "286", 2, 0)
	// A RIGHT JOIN must return the unmatched rows of its right table.
	check(db, "SELECT COUNT(*) FROM o RIGHT JOIN c ON c.id = o.cid WHERE c.id < 102", "2002", 1, 1)

	// Inside a transaction the indexed paths see its own writes.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, s := range []string{
		"INSERT INTO c VALUES (5000, 'new')",
		"INSERT INTO o VALUES (5000, 5000, 1)",
		"UPDATE c SET name = 'changed' WHERE id = 77",
		"DELETE FROM o WHERE id = 377",
	} {
		if _, err := tx.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	check(tx, "SELECT o.id, c.name FROM o JOIN c ON c.id = o.cid WHERE o.id IN (5000, 177, 377) ORDER BY o.id", "177|changed;5000|new", 0, 0)
	check(tx, "SELECT c.name, COUNT(*) FROM o JOIN c ON c.id = o.cid WHERE o.cid = 77 GROUP BY c.name", "changed|19", 0, 0)
	check(tx, "SELECT o.id, c.name FROM o JOIN c ON c.id = o.cid WHERE c.id = 5000", "5000|new", 0, 0)
}
