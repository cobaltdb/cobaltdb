package integration

import (
	"strings"
	"testing"
)

// (a, b) op (SELECT x, y) compares the row with the subquery's single
// row, as MySQL 8.4 does: NULL without a row, 1242 with several, 1241
// for a column count mismatch; the subquery may be correlated and may
// stand on either side.
func TestRowComparedWithSubquery(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE a (id INT PRIMARY KEY, v VARCHAR(5), n INT)")
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, aid INT, w VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (1,'x',10),(2,'y',20),(3,NULL,30),(4,'z',40)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (10,1,'x'),(11,2,'q'),(12,4,'z')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT (1,2) = (SELECT 1, 2), (SELECT 1, 2) = (1, 2), (1,2) <> (SELECT 1, 3), (1, NULL) = (SELECT 1, 2), (1,2) > (SELECT 1, 1 FROM a WHERE 0), (2,1) > (SELECT 1, 5), (SELECT 1, 5) < (2, 1)", "true|true|true|NULL|NULL|true|true"},
		{"SELECT id FROM a WHERE (id, v) = (SELECT 2, 'y')", "2"},
		{"SELECT id FROM a WHERE (id, v) = (SELECT aid, w FROM b WHERE b.aid = a.id) ORDER BY id", "1;4"},
		{"SELECT id, (id, v) <> (SELECT aid, w FROM b WHERE b.aid = a.id) FROM a ORDER BY id", "1|false;2|true;3|NULL;4|false"},
		{"SELECT id FROM a WHERE (id, n) >= (SELECT 2, 20) ORDER BY id", "2;3;4"},
		{"SELECT id FROM a WHERE (SELECT aid, w FROM b WHERE id = 12) = (id, v)", "4"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT id FROM a WHERE (id, v) = (SELECT aid, w FROM b)"); err == nil || !strings.Contains(err.Error(), "instead of 1") {
		t.Fatalf("several rows: %v", err)
	}
	if _, err := db.Query(ctx, "SELECT id FROM a WHERE (id, v) = (SELECT aid FROM b WHERE id = 10)"); err == nil || !strings.Contains(err.Error(), "Operand should contain 2 column(s)") {
		t.Fatalf("column count: %v", err)
	}
	mustExec(t, db, ctx, "UPDATE a SET n = n + 1 WHERE (id, v) = (SELECT aid, w FROM b WHERE id = 10)")
	mustExec(t, db, ctx, "DELETE FROM b WHERE (aid, w) = (SELECT 2, 'q')")
	if got := rowsToStr(t, db, ctx, "SELECT (SELECT n FROM a WHERE id = 1), (SELECT COUNT(*) FROM b)"); got != "11|2" {
		t.Fatalf("after UPDATE/DELETE: %q", got)
	}
}
