package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNaturalAndUsingJoinsWithJoinGroups pins NATURAL and USING joins next
// to a parenthesized join group, a NATURAL JOIN (b NATURAL JOIN c) and
// a JOIN (b JOIN c USING (id)) USING (id): the group's columns were not
// matched, so the join became a cross join with every column of both
// sides. The common columns join, appear once (the right side's first for
// RIGHT JOIN) and are ambiguous when a side has two (1052). CROSS JOIN
// ... USING parses. Results are MySQL 8.4's.
func TestNaturalAndUsingJoinsWithJoinGroups(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE a (id INT, x INT)", "CREATE TABLE b (id INT, y INT)",
		"CREATE TABLE c (id INT, y INT, z INT)", "CREATE TABLE d (id INT, w INT)",
		"INSERT INTO a VALUES (1, 10), (2, 20), (3, 30)",
		"INSERT INTO b VALUES (1, 100), (2, 200), (4, 400)",
		"INSERT INTO c VALUES (1, 100, 7), (2, 999, 8), (5, 500, 9)",
		"INSERT INTO d VALUES (1, 70), (3, 90)",
	} {
		mustExec(t, db, ctx, q)
	}
	cases := []struct{ q, want string }{
		{"SELECT * FROM a NATURAL JOIN (b NATURAL JOIN c) ORDER BY id", "1|10|100|7"},
		{"SELECT * FROM a JOIN (b JOIN c USING (id)) USING (id) ORDER BY id", "1|10|100|100|7;2|20|200|999|8"},
		{"SELECT * FROM a LEFT JOIN (b NATURAL JOIN c) USING (id) ORDER BY id", "1|10|100|7;2|20|NULL|NULL;3|30|NULL|NULL"},
		{"SELECT * FROM a NATURAL LEFT JOIN (b JOIN c USING (id, y)) ORDER BY id", "1|10|100|7;2|20|NULL|NULL;3|30|NULL|NULL"},
		{"SELECT a.x, b.y, id FROM a JOIN (b JOIN d USING (id)) USING (id) ORDER BY id", "10|100|1"},
		{"SELECT * FROM a JOIN (b JOIN (c JOIN d USING (id)) USING (id)) USING (id)", "1|10|100|100|7|70"},
		{"SELECT * FROM a RIGHT JOIN (b JOIN c USING (id)) USING (id) ORDER BY id", "1|100|100|7|10;2|200|999|8|20"},
		{"SELECT COUNT(*), SUM(x) FROM a NATURAL JOIN (b NATURAL JOIN c)", "1|10"},
		{"SELECT id, z FROM a NATURAL JOIN (b NATURAL JOIN c) WHERE z > 5 ORDER BY id", "1|7"},
		{"SELECT * FROM a CROSS JOIN b USING (id) ORDER BY id", "1|10|100;2|20|200"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	for _, q := range []string{
		"SELECT * FROM d JOIN (a JOIN b ON a.id = b.id) ON d.id = a.id NATURAL JOIN c",
		"SELECT * FROM a JOIN (b, d) USING (id)",
	} {
		if got := rowsToStr(t, db, ctx, q); !strings.Contains(got, "Column 'id' in from clause is ambiguous") {
			t.Errorf("%s = %s, want 1052", q, got)
		}
	}
}
