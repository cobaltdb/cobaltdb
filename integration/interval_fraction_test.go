package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestIntervalFractions pins MySQL 8.4's handling of fractional INTERVAL
// amounts and fractional results: a number of days, hours or months
// rounds half away from zero (INTERVAL 1.5 DAY was 1 day), a string is
// read up to its fraction, seconds keep their fraction (1.5 SECOND was
// 1 s, TIMESTAMPADD too), a date-time result shows six fractional digits
// only when it has microseconds (+ 1000000 MICROSECOND printed .000000),
// and FROM_UNIXTIME keeps the argument's decimals (it dropped them).
func TestIntervalFractions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ q, want string }{
		{"SELECT DATE_ADD('2024-01-01', INTERVAL 1.5 DAY), DATE_ADD('2024-01-01', INTERVAL 1.4 DAY), DATE_ADD('2024-01-01', INTERVAL -1.5 DAY), DATE_ADD('2024-01-01', INTERVAL 2.5 MONTH)",
			"2024-01-03|2024-01-02|2023-12-30|2024-04-01"},
		{"SELECT DATE_ADD('2024-01-01 10:00:00', INTERVAL 1.5 HOUR), DATE_ADD('2024-01-01', INTERVAL 1.5 MINUTE), DATE_ADD('2024-01-01', INTERVAL '2.7' DAY), DATE_ADD('2024-01-01', INTERVAL 1.5e0 DAY)",
			"2024-01-01 12:00:00|2024-01-01 00:02:00|2024-01-03|2024-01-03"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL 1.5 SECOND), DATE_ADD('2024-01-01', INTERVAL '1.5' SECOND), DATE_ADD('2024-01-01', INTERVAL 1.000001 SECOND), TIMESTAMPADD(SECOND, 1.5, '2024-01-01')",
			"2024-01-01 00:00:01.500000|2024-01-01 00:00:01.500000|2024-01-01 00:00:01.000001|2024-01-01 00:00:01.500000"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL 1 MICROSECOND), DATE_ADD('2024-01-01', INTERVAL 1000000 MICROSECOND), DATE_ADD('2024-01-01 10:00:00', INTERVAL 0 MICROSECOND)",
			"2024-01-01 00:00:00.000001|2024-01-01 00:00:01|2024-01-01 10:00:00"},
		{"SELECT FROM_UNIXTIME(1718445600.5), FROM_UNIXTIME(1718445600.123456789), FROM_UNIXTIME('1718445600.5'), FROM_UNIXTIME(1718445600)",
			"2024-06-15 10:00:00.5|2024-06-15 10:00:00.123457|2024-06-15 10:00:00.500000|2024-06-15 10:00:00"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s =\n  %s\nwant\n  %s", c.q, got, c.want)
		}
	}
}
