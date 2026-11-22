package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTemporalExpressionComparedWithNumber pins MySQL 8.4: a temporal
// expression (CAST AS DATE/DATETIME/TIME, DATE(), CURDATE(), d + INTERVAL)
// compared with a number compares as its number - DATE('2024-01-01') =
// 20240101 is true - while a column reads the number as a date. The
// expression's text was compared with the number as a string (false).
func TestTemporalExpressionComparedWithNumber(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (d DATE, dt DATETIME)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES ('2024-01-01', '2024-01-01 00:00:00')")
	for q, want := range map[string]string{
		"SELECT CAST('2024-01-01' AS DATE) = 20240101, DATE('2024-01-01') = 20240101, CURDATE() > 20000101":                   "true|true|true",
		"SELECT CAST('10:00:00' AS TIME) = 100000, CAST('2024-01-01 10:00:00' AS DATETIME) = 20240101100000":                  "true|true",
		"SELECT CAST('2024-01-01' AS DATETIME) = 20240101, CAST('2024-01-01' AS DATE) = 240101, DATE(dt) <=> 20240101 FROM t": "false|false|true",
		"SELECT d + INTERVAL 1 DAY = 20240102, dt = 20240101, d = 240101 FROM t":                                              "true|true|true",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// TestYearZeroDayArithmetic pins MySQL 8.4: interval arithmetic of days
// and shorter units whose result falls in year 0 has the date part
// 0000-00-00 (get_date_from_daynr), month units keep the date.
func TestYearZeroDayArithmetic(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT DATE_SUB('0001-01-01', INTERVAL 1 DAY), DATE_ADD('0000-01-01', INTERVAL 1 DAY), DATE_ADD('0000-12-31', INTERVAL 1 DAY)": "0000-00-00|0000-00-00|0001-01-01",
		"SELECT DATE_SUB('0001-01-01 00:00:00', INTERVAL 1 SECOND), DATE_ADD('0000-06-01', INTERVAL 1 HOUR)":                            "0000-00-00 23:59:59|0000-00-00 01:00:00",
		"SELECT DATE_SUB('0001-01-01', INTERVAL 1 MONTH), ADDDATE('0000-06-01', 1), '0001-01-01' - INTERVAL 1 WEEK":                     "0000-12-01|0000-00-00|0000-00-00",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
