package integration

import "testing"

// TestUpdateDerivedTableFirst pins MySQL's multi-table UPDATE whose first
// table is a derived table: `UPDATE (SELECT ...) AS x, t SET t.c = x.a`
// `UPDATE (SELECT ...) AS x [LEFT] JOIN t ON ... SET ...` update t. The
// parser refused them ("expected UPDATE target table").
func TestUpdateDerivedTableFirst(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE u1 (id INT PRIMARY KEY, e INT)",
		"CREATE TABLE src (k INT, a INT)",
		"INSERT INTO u1 VALUES (1, 0), (2, 0), (3, 0)",
		"INSERT INTO src VALUES (1, 5), (1, 6), (2, 7)",
		"UPDATE (SELECT k, SUM(a) AS a FROM src GROUP BY k) x, u1 SET u1.e = x.a WHERE u1.id = x.k",
		"UPDATE (SELECT 3 AS k, 9 AS a) AS x JOIN u1 ON u1.id = x.k SET e = x.a + 1",
		"UPDATE (SELECT 1 AS k) AS x INNER JOIN u1 ON u1.id = x.k JOIN src ON src.k = u1.id SET u1.e = u1.e + src.a WHERE src.a = 6",
	} {
		mustExec(t, db, ctx, s)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, e FROM u1 ORDER BY id"), "1|17;2|7;3|10"; got != want {
		t.Fatalf("u1 = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "UPDATE (SELECT 1 AS k UNION ALL SELECT 4) AS x LEFT JOIN u1 ON u1.id = x.k SET u1.e = 0")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, e FROM u1 ORDER BY id"), "1|0;2|7;3|10"; got != want {
		t.Fatalf("after LEFT JOIN update u1 = %s, want %s", got, want)
	}
}
