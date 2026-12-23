package engine

import (
	"context"
	"strings"
	"testing"
)

// IF, COALESCE, CASE and MIN of numeric arguments are numbers, which a
// JSON column refuses over the MySQL protocol (3140), while a string
// branch makes the result a string, parsed as JSON. A multi-table UPDATE
// converts a JSON extraction like a single-table one (3156 into a DATE,
// 1265 into an ENUM), and an UPDATE of another column keeps a row whose
// ENUM holds the error value ” a non-strict write left, as MySQL 8.4 does.
func TestJSONBranchesJoinedUpdateAndEnumErrorValue(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE s (id INT PRIMARY KEY, d DECIMAL(8,3), f DOUBLE, i INT, v VARCHAR(10))",
		"INSERT INTO s VALUES (1, 1.5, 2.5, 1, '7')",
		"CREATE TABLE j (id INT PRIMARY KEY, c JSON)",
		"CREATE TABLE e (id INT PRIMARY KEY, en ENUM('a','b','c'), dt DATE)",
		"INSERT INTO e VALUES (1, 'a', '2024-01-01')")
	for _, q := range []string{
		"INSERT INTO j VALUES (1, IF(1, 1.5, 2))",
		"INSERT INTO j VALUES (2, COALESCE(NULL, 4))",
		"INSERT INTO j SELECT 3, IF(i > 0, d, f) FROM s",
		"INSERT INTO j SELECT 4, CASE WHEN i > 0 THEN d END FROM s",
		"INSERT INTO j SELECT 5, MAX(i) FROM s",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "may need CAST") {
			t.Errorf("%s: %v, want 3140", q, err)
		}
	}
	execAll(t, db, ctx,
		"INSERT INTO j VALUES (6, IF(1, 1, 'a'))",
		"INSERT INTO j SELECT 7, IF(i > 0, v, f) FROM s")
	for q, want := range map[string]string{
		"UPDATE e t JOIN s ON s.id = t.id SET t.dt = JSON_EXTRACT('[1, 2.5]', '$[1]')": "Invalid JSON value for CAST to DATE",
		"UPDATE e t JOIN s ON s.id = t.id SET t.en = JSON_EXTRACT('[1, 2.5]', '$[1]')": "Data truncated",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	execAll(t, db, ctx,
		"UPDATE IGNORE e SET en = 'zz'",
		"UPDATE e SET dt = '2024-02-02'",
		"UPDATE e t JOIN s ON s.id = t.id SET t.dt = '2024-03-03'")
	if got, want := queryRowsText(t, db, ctx, "SELECT CONCAT('[', en, ']'), dt FROM e"), "[],2024-03-03"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT c FROM j ORDER BY id"), "1 7"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
