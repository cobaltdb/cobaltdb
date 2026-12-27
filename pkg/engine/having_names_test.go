package engine

import (
	"strings"
	"testing"
)

// In a MySQL session a HAVING column outside aggregates and subqueries
// must be a select alias, a select item (also aliased or under a star), a
// GROUP BY column or an outer query's column, else 1054 'having clause'
// (MySQL 8.4's answers); the embedded API keeps HAVING over any column.
func TestHavingNamesSelectOrGroupColumns(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true)
	sess.SetOnlyFullGroupByChecks(true) // a MySQL protocol session
	ctx := WithSession(t.Context(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE hv (id INT PRIMARY KEY, a INT, b INT)",
		"INSERT INTO hv VALUES (1, 1, 5), (2, 2, 6)",
	)
	for _, c := range []struct{ q, want string }{
		{"SELECT a FROM hv HAVING b > 5", "b"},
		{"SELECT a+b FROM hv HAVING b > 5", "b"},
		{"SELECT a FROM hv HAVING hv.b > 5", "hv.b"},
		{"SELECT COUNT(*) FROM hv HAVING b > 5", "b"},
		{"SELECT a FROM hv GROUP BY b+0 HAVING b > 5", "b"},
		{"SELECT DISTINCT a FROM hv HAVING b > 0", "b"},
		{"SELECT a FROM hv GROUP BY a WITH ROLLUP HAVING b > 0", "b"},
		{"SELECT a, (SELECT 1 FROM hv h2 HAVING h2.b > 0 LIMIT 1) FROM hv", "h2.b"},
		{"SELECT a FROM (SELECT a, b FROM hv) d HAVING b > 0", "b"},
		{"WITH c AS (SELECT a, b FROM hv) SELECT a FROM c HAVING b > 0", "b"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			rows.Close()
		}
		want := "Unknown column '" + c.want + "' in 'having clause'"
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", c.q, err, want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT a+b AS b FROM hv HAVING b > 5", "6 8"},
		{"SELECT b+0 FROM hv GROUP BY b HAVING b > 5", "6"},
		{"SELECT h.a FROM hv h HAVING a > 1", "2"},
		{"SELECT a FROM hv h HAVING h.a > 1", "2"},
		{"SELECT hv.* FROM hv HAVING b > 5", "2,2,6"},
		{"SELECT a, b x FROM hv HAVING b > 5", "2,6"},
		{"SELECT a FROM hv HAVING (SELECT b) > 5", "2"},
		{"SELECT a, COUNT(*) FROM hv GROUP BY a HAVING COUNT(b) > 0 AND a > 1", "2,1"},
		// In a join a bare name reads the select item of that column.
		{"SELECT x.a FROM hv x JOIN hv y ON x.id = y.id HAVING a > 1", "2"},
		{"SELECT x.*, y.id FROM hv x JOIN hv y ON x.id = y.id HAVING a > 1", "2,2,6,2"},
		// An outer query's column.
		{"SELECT a FROM hv WHERE id IN (SELECT id FROM hv HAVING a > 1)", "2"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	// The embedded API reads any column.
	plain, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	execAll(t, plain, t.Context(), "CREATE TABLE hv (id INT PRIMARY KEY, a INT, b INT)", "INSERT INTO hv VALUES (1, 1, 5), (2, 2, 6)")
	if got := queryRowsText(t, plain, t.Context(), "SELECT a FROM hv HAVING b > 5"); got != "2" {
		t.Errorf("embedded HAVING b: got %q", got)
	}
}
