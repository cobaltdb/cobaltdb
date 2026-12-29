package engine

import "testing"

// TestLenientEnumEmptyAndDateNumberWarnings pins MySQL's non-strict
// warnings: ” written to an ENUM without that member is 1265 (once,
// like a number that is no position), an UPDATE of another column does
// not warn about a stored ”, and a number naming no date written to a
// DATE column is 1265 "Data truncated", not 1292.
func TestLenientEnumEmptyAndDateNumberWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE le (e ENUM('a','b'), u INT, d DATE)",
		"SET sql_mode = ''",
		"INSERT INTO le (e) VALUES (''), (3)")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Warning,0,Data truncated for column 'e' at row 1 Warning,0,Data truncated for column 'e' at row 2" {
		t.Errorf("INSERT warnings: %q", got)
	}
	execAll(t, db, ctx, "UPDATE le SET u = 1")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "" {
		t.Errorf("UPDATE of another column warned: %q", got)
	}
	execAll(t, db, ctx, "INSERT INTO le (d) VALUES (20240230)")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Warning,0,Data truncated for column 'd' at row 1" {
		t.Errorf("date number warnings: %q", got)
	}
}
