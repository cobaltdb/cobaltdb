package integration

import (
	"strings"
	"testing"
)

// A string written to a numeric primary key ('7' into an INTEGER key, as
// PHP's PDO and other drivers send values) was keyed as text while the
// row held 7: lookups by the key missed the row, so UPDATE/DELETE ...
// WHERE id = 7 (or '7') changed nothing, REPLACE failed with a duplicate
// key, LOAD DATA REPLACE failed, and 7 and '7' could both be inserted.
func TestStringValueForNumericPrimaryKey(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	exec := func(q string) int64 {
		t.Helper()
		res, err := db.Exec(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return res.RowsAffected
	}
	exec("CREATE TABLE ld (id INT PRIMARY KEY, name VARCHAR(20), score DOUBLE)")
	exec("CREATE TABLE fk (id DOUBLE PRIMARY KEY, name VARCHAR(20))")
	exec("INSERT INTO ld (id, name) VALUES ('7', 'x')")
	if _, err := db.Exec(ctx, "INSERT INTO ld (id, name) VALUES (7, 'dup')"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("7 next to '7': %v", err)
	}
	if n := exec("UPDATE ld SET name = 'u' WHERE id = 7"); n != 1 {
		t.Errorf("UPDATE WHERE id = 7 changed %d rows", n)
	}
	if n := exec("UPDATE ld SET id = '10' WHERE id = '7'"); n != 1 {
		t.Errorf("UPDATE of the key changed %d rows", n)
	}
	if n := exec("DELETE FROM ld WHERE id = 10"); n != 1 {
		t.Errorf("DELETE WHERE id = 10 removed %d rows", n)
	}
	exec("REPLACE INTO ld (id, name) VALUES ('5', 'y')")
	exec("REPLACE INTO ld (id, name) VALUES ('5', 'z')")
	if _, err := db.Exec(ctx, "INSERT INTO ld (id, name) VALUES (?, 'p')", "6"); err != nil {
		t.Fatal(err)
	}
	if n := exec("DELETE FROM ld WHERE id = 6"); n != 1 {
		t.Errorf("bound '6': DELETE WHERE id = 6 removed %d rows", n)
	}
	exec("INSERT INTO fk VALUES ('2.5', 'a')")
	if n := exec("DELETE FROM fk WHERE id = 2.5"); n != 1 {
		t.Errorf("DOUBLE key: DELETE removed %d rows", n)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, name FROM ld ORDER BY id"); got != "5|z" {
		t.Errorf("rows = %s", got)
	}
}
