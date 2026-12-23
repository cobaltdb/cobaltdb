package engine

import (
	"context"
	"testing"
)

// A DOUBLE written to a YEAR column is truncated, as MySQL's
// Field_year::store(double) does (99.9e0 is 1999), while a DECIMAL or a
// string rounds (1.5 is 2002).
func TestYearColumnTruncatesDoubles(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE y (id INT PRIMARY KEY, y YEAR, f DOUBLE)",
		"INSERT INTO y (id, y) VALUES (1, 1.5e0), (2, 1.5), (3, '1.5'), (4, 69.5e0), (5, 69.5), (6, 99.9e0)",
		"INSERT INTO y (id, f) VALUES (7, 0.5)",
		"INSERT INTO y (id, y) SELECT 8, f + 1 FROM y WHERE id = 7")
	if got, want := queryRowsText(t, db, ctx, "SELECT y FROM y WHERE id <> 7 ORDER BY id"), "2001 2002 2002 2069 1970 1999 2001"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A date-time number written to a TIME column is its time part, rounded
// to the column's digits (number_to_time), and a non-strict write of a
// date reads its leading number, as MySQL 8.4 does.
func TestTimeColumnDatetimeNumbers(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE tt (id INT PRIMARY KEY, t TIME, t1 TIME(1))",
		"INSERT INTO tt (id, t) VALUES (1, 19991231235959.999), (2, 20240229123000.123), (3, 19991231235959.4)",
		"INSERT IGNORE INTO tt (id, t1) VALUES (4, '2024-02-29')")
	if got, want := queryRowsText(t, db, ctx, "SELECT t, t1 FROM tt ORDER BY id"), "24:00:00,<nil> 12:30:00,<nil> 23:59:59,<nil> <nil>,00:20:24.0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
