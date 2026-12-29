package engine

import (
	"strings"
	"testing"
)

// A JSON column read as a number follows MySQL's JSON rules: true is 1,
// a string its number, null, arrays, objects and other strings 0 with
// warning 3156 (the error of a strict data change); its text was read as
// a string ('true' + 0 was 0 with 1292).
func TestJSONColumnReadAsNumber(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE jcn (id INT PRIMARY KEY, j JSON, k JSON)",
		`INSERT INTO jcn VALUES (1, '{}', '[1]'), (2, '"x"', '3'), (3, 'true', '"5"'), (4, '1.5', '"5x"')`)
	if got := queryRowsText(t, db, ctx, "SELECT j + 0, k + 0, ABS(j), CEIL(j), CAST(j AS SIGNED), CAST(k AS DOUBLE) FROM jcn ORDER BY id"); got != "0,0,0,0,0,0 0,3,0,0,0,3 1,5,1,1,1,5 1.5,5,1.5,2,2,5" {
		t.Errorf("numbers:\n%s", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT SUM(j), AVG(k) FROM jcn"); got != "2.5,3.25" {
		t.Errorf("aggregates %s", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT SUM(j) FROM jcn GROUP BY id > 2 ORDER BY 1"); got != "0 2.5" {
		t.Errorf("grouped %s", got)
	}
	_ = queryRowsText(t, db, ctx, "SELECT j + 0 FROM jcn WHERE id = 1")
	if w := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(w, "Invalid JSON value for CAST to DOUBLE from column j at row 1") {
		t.Errorf("warning %q", w)
	}
	if _, err := db.Exec(ctx, "UPDATE jcn SET id = id + j + 10 WHERE id = 1"); err == nil || !strings.Contains(err.Error(), "Invalid JSON value for CAST to DOUBLE") {
		t.Errorf("strict UPDATE: %v", err)
	}
	if _, err := db.Exec(ctx, "UPDATE jcn SET id = id + j + 10 WHERE id = 3"); err != nil {
		t.Errorf("UPDATE of true: %v", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT id FROM jcn WHERE k = '\"5\"' OR id = 14 ORDER BY id"); !strings.Contains(got, "14") {
		t.Errorf("true + 10 + 3 is 14: %s", got)
	}
}
