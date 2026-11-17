package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTimePlusInterval pins MySQL 8.4's TIME + INTERVAL of a time unit:
// a TIME, keeping the value's fractional digits (a TIME(2) column's
// '-12:30:00.50' + INTERVAL 1 HOUR is '-11:30:00.50'); it was NULL.
func TestTimePlusInterval(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tt (id INT PRIMARY KEY, t TIME(2))")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES (1, '-12:30:00.5'), (2, '100:00:00')")
	q := "SELECT t + INTERVAL 1 HOUR, t - INTERVAL 90 SECOND, DATE_ADD(t, INTERVAL 30 MINUTE), t + INTERVAL '1:30' HOUR_MINUTE FROM tt ORDER BY id"
	want := "-11:30:00.50|-12:31:30.50|-12:00:00.50|-11:00:00.50;101:00:00.00|99:58:30.00|100:30:00.00|101:30:00.00"
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// TestMixedDateDatetimeResult pins MySQL 8.4's type of an expression
// choosing between a DATE and a DATETIME (COALESCE, IFNULL, IF, CASE, MAX
// of one): DATETIME, so a DATE value reads with midnight - with the
// DATETIME's fractional digits - instead of as a bare date.
func TestMixedDateDatetimeResult(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, d DATE, dt DATETIME, f DATETIME(3))")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (1, '2024-03-10', '2024-03-10 08:00:00', '2024-01-01 00:00:00.5'), (2, NULL, '2024-01-01 00:00:00', NULL)")
	q := "SELECT IFNULL(d, dt), COALESCE(d, dt), IF(id = 1, d, dt), CASE WHEN id = 1 THEN d ELSE dt END, IF(id = 1, d, f) FROM dd ORDER BY id"
	want := "2024-03-10 00:00:00|2024-03-10 00:00:00|2024-03-10 00:00:00|2024-03-10 00:00:00|2024-03-10 00:00:00.000;" +
		"2024-01-01 00:00:00|2024-01-01 00:00:00|2024-01-01 00:00:00|2024-01-01 00:00:00|NULL"
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT MAX(COALESCE(d, dt)) FROM dd"); got != "2024-03-10 00:00:00" {
		t.Errorf("MAX(COALESCE(d, dt)) = %s", got)
	}
}
