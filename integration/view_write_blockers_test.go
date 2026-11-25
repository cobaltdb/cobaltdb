package integration

import (
	"strings"
	"testing"
)

// Writes through a view with a window function, a subquery in its select
// list (INSERT and DELETE) or a WHERE subquery reading the table it
// changes are refused as in MySQL 8.4 (1288/1471); they went through to
// the base table. IS_UPDATABLE follows MySQL's answers.
func TestViewWriteBlockers(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE wb (id INT PRIMARY KEY, a INT, b INT)",
		"CREATE TABLE wc (id INT PRIMARY KEY, d INT)",
		"INSERT INTO wb VALUES (1, 2, 3), (2, 3, 4)",
		"INSERT INTO wc VALUES (1, 1), (2, 2)",
		"CREATE VIEW w1 AS SELECT id, a, (SELECT MAX(b) FROM wb) AS mb FROM wb",
		"CREATE VIEW w2 AS SELECT id, a FROM wb WHERE a > (SELECT MIN(a) FROM wb)",
		"CREATE VIEW w3 AS SELECT id, a, ROW_NUMBER() OVER (ORDER BY a, id) AS rn FROM wb",
		"CREATE VIEW w4 AS SELECT id, a FROM wb WHERE id IN (SELECT 1)",
		"CREATE VIEW w6 AS SELECT wb.id, wb.a, x.b FROM wb JOIN wb x ON x.id = wb.id WHERE wb.a > (SELECT MIN(a) FROM wb)",
		"CREATE VIEW w8 AS SELECT wb.id, wb.a, wc.d FROM wb JOIN wc ON wc.id = wb.id WHERE wb.a > (SELECT MIN(d) FROM wc)",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"UPDATE w3 SET a = 9 WHERE id = 1", "The target table w3 of the UPDATE is not updatable"},
		{"INSERT INTO w3 (id, a) VALUES (5, 5)", "The target table w3 of the INSERT is not insertable-into"},
		{"DELETE FROM w3 WHERE id = 1", "The target table w3 of the DELETE is not updatable"},
		{"UPDATE w2 SET a = 9 WHERE id = 2", "The target table w2 of the UPDATE is not updatable"},
		{"DELETE FROM w1 WHERE id = 2", "The target table w1 of the DELETE is not updatable"},
		{"INSERT INTO w1 (id, a) VALUES (5, 5)", "The target table w1 of the INSERT is not insertable-into"},
		{"UPDATE w6 SET a = 1 WHERE id = 1", "The target table w6 of the UPDATE is not updatable"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	mustExec(t, db, ctx, "UPDATE w1 SET a = 7 WHERE id = 1")
	mustExec(t, db, ctx, "UPDATE w4 SET a = a + 1 WHERE id = 1")
	mustExec(t, db, ctx, "UPDATE w8 SET a = a + 1 WHERE id = 2")
	if got := rowsToStr(t, db, ctx, "SELECT * FROM wb ORDER BY id"); got != "1|8|3;2|4|4" {
		t.Errorf("wb = %q", got)
	}
	got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, IS_UPDATABLE FROM information_schema.VIEWS ORDER BY 1")
	if want := "w1|NO;w2|NO;w3|NO;w4|YES;w6|YES;w8|YES"; got != want {
		t.Errorf("IS_UPDATABLE = %q, want %q", got, want)
	}
}
