package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDecimalDivisionKeepsNineDigitWords pins MySQL 8.4's DECIMAL
// division: the quotient keeps whole words of nine fraction digits,
// truncated, and is used as is (1/3 is 0.333333333, shown as 0.3333), so
// 1/3*3 = 1 is false and FLOOR(1/3*3) is 0; ROUND/TRUNCATE of a DECIMAL
// keep at most its scale (TRUNCATE(2/3, 8) is 0.6666, TRUNCATE(1.255, 5)
// 1.255); CAST of a double to DECIMAL goes through its shortest text;
// TIMEDIFF of a date-time and a date is NULL; a date-time may be written
// with a T and no seconds.
func TestDecimalDivisionKeepsNineDigitWords(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE z (i INT, d DECIMAL(10,3))")
	mustExec(t, db, ctx, "INSERT INTO z VALUES (2, 2.000)")
	for q, want := range map[string]string{
		"SELECT FLOOR(1/3*3), 1/3*3 = 1, 1/7*7 = 1, 1/3 + 1/3 + 1/3 = 1, 10/4 = 2.5":                         "0|false|false|false|true",
		"SELECT CAST(CAST(1/3 AS DECIMAL(20,10)) AS CHAR)":                                                   "0.3333333330",
		"SELECT CAST(CAST((1/3)/3 AS DECIMAL(30,20)) AS CHAR)":                                               "0.11111111100000000000",
		"SELECT CAST(CAST(1.5/7 AS DECIMAL(30,20)) AS CHAR)":                                                 "0.21428571400000000000",
		"SELECT CAST(CAST(7/3/3 AS DECIMAL(30,20)) AS CHAR)":                                                 "0.77777777766666666600",
		"SELECT CAST(CAST(i/3*3 AS DECIMAL(30,20)) AS CHAR), FLOOR(d/3*3) FROM z":                            "1.99999999800000000000|1",
		"SELECT CONCAT(i/7), CONCAT(FLOOR(d*100)/100), CONCAT(CEIL(i/3)/2), LENGTH(i/3) FROM z":              "0.2857|2.0000|0.5000|6",
		"SELECT CAST(CAST(AVG(d)/3 AS DECIMAL(40,25)) AS CHAR) FROM z":                                       "0.6666666666666666660000000",
		"SELECT CAST(CAST(TRUNCATE(2/3, 8) AS DECIMAL(20,10)) AS CHAR)":                                      "0.6666000000",
		"SELECT CAST(CAST(TRUNCATE(1.255, 5) AS DECIMAL(20,10)) AS CHAR)":                                    "1.2550000000",
		"SELECT CAST(CAST(2/3e0 AS DECIMAL(30,20)) AS CHAR)":                                                 "0.66666666666666660000",
		"SELECT TIMEDIFF('2024-03-10 12:34:56', '2024-01-01') IS NULL, TIMEDIFF('2024-03-10', '2024-01-01')": "true|00:00:00",
		"SELECT DATE('2024-03-10T12:00'), TIMESTAMP('2024-03-10T12:00')":                                     "2024-03-10|2024-03-10 12:00:00",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
