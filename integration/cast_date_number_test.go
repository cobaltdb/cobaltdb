package integration

import (
	"context"
	"testing"
)

// TestCastShortDateNumbers pins MySQL 8.4's results: CAST(n AS DATE |
// DATETIME) reads a number as number_to_datetime does, so numbers shorter
// than YYMMDD are YYMMDD with leading zeros (1111 is 2000-11-11, 101 is
// 2000-01-01); they were NULL.
func TestCastShortDateNumbers(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(),
		"SELECT CAST(1111 AS DATE), CAST(101 AS DATE), CAST(991111 AS DATE), CAST(1111 AS DATETIME), CAST(100 AS DATE), CAST(20240230 AS DATE)")
	if want := "2000-11-11|2000-01-01|1999-11-11|2000-11-11 00:00:00|NULL|NULL"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
