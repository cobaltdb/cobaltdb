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
