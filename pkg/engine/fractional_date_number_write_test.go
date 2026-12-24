package engine

import (
	"strings"
	"testing"
)

// Temporal column writes as MySQL 8.4 reads them: a date number with a
// fraction is 1292 (lenient: the date, 1265), digit text whose digits end
// before the seconds reads '.' as a delimiter, and dropping a DATE's time
// or a TIME's date notes it (1292 strict, 1265 lenient; codes are the
// protocol's, 0 here).
func TestFractionalDateNumberWrites(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "CREATE TABLE fw (id INT PRIMARY KEY, c DATETIME(2), d DATE, t TIME)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO fw (id, c) VALUES (1, 20000103.5)"); err == nil || !strings.Contains(err.Error(), "20000103.5") {
		t.Fatalf("strict fractional date number: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT IGNORE INTO fw (id, c, d) VALUES (1, 20000103.5e0, 103.5)"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Data truncated for column 'c' at row 1 Warning,0,Data truncated for column 'd' at row 1"; got != want {
		t.Errorf("IGNORE warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "INSERT INTO fw (id, c, d, t) VALUES (2, '20000103.123', '2000-01-03 10:00:00', '2000-01-03 10:00:00')"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Note,0,Incorrect date value: '2000-01-03 10:00:00' for column 'd' at row 1 Note,0,Incorrect time value: '2000-01-03 10:00:00' for column 't' at row 1"; got != want {
		t.Errorf("strict notes = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "UPDATE IGNORE fw SET d = 20000103123456.5, t = NOW() WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Note,0,Data truncated for column 'd' at row 1"; got != want {
		t.Errorf("IGNORE notes = %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT c, d FROM fw ORDER BY id"), "2000-01-03 00:00:00.00,2000-01-03 2000-01-03 12:03:00.00,2000-01-03"; got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
	// A TIME into a DATE is rounded to the second first, and a negative
	// time below a second keeps its sign.
	if _, err := db.Exec(ctx, "INSERT INTO fw (id, d) VALUES (3, CAST('23:59:59.6' AS TIME(1))), (4, CAST('-00:00:00.6' AS TIME(1)))"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Note,0,Incorrect date value: '-00:00:00' for column 'd' at row 2"; got != want {
		t.Errorf("TIME notes = %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT DATEDIFF(d, CURDATE()) FROM fw WHERE id > 2 ORDER BY id"), "1 -1"; got != want {
		t.Errorf("TIME dates = %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT CAST('-00:00:00.6' AS TIME(1)), CAST('-00:00:00' AS TIME), CAST(-0.0 AS TIME)"), "-00:00:00.6,-00:00:00,00:00:00"; got != want {
		t.Errorf("CAST AS TIME = %q, want %q", got, want)
	}
}
