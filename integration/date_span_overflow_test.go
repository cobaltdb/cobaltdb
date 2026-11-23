package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Date arithmetic over MySQL's whole date range: DATEDIFF and
// TIMESTAMPDIFF went through a time.Duration, which saturates past 292
// years (DATEDIFF('9999-12-31', '1970-01-01') was 106751), UNIX_TIMESTAMP
// and FROM_UNIXTIME stop at 3001-01-18 23:59:59 UTC, and TIME +
// INTERVAL past 838:59:59 is NULL (it was clamped). MySQL 8.4's results.
func TestDateSpanOverflow(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT DATEDIFF('9999-12-31', '1970-01-01'), DATEDIFF('0001-01-01', '9999-12-31'), DATEDIFF('2024-03-01', '2024-02-28 23:59:59')": "2932896|-3652058|2",
		"SELECT TIMESTAMPDIFF(SECOND, '0001-01-01', '9999-12-31'), TIMESTAMPDIFF(MICROSECOND, '0001-01-01', '9999-12-31')":                 "315537811200|315537811200000000",
		"SELECT TIMESTAMPDIFF(DAY, '1000-01-01', '9999-12-31'), TIMESTAMPDIFF(HOUR, '1000-01-01', '9999-12-31')":                           "3287181|78892344",
		"SELECT TIMESTAMPDIFF(WEEK, '0001-01-01', '9999-12-31'), TIMESTAMPDIFF(MINUTE, '2024-01-01 00:00:59', '2024-01-01 00:00:00')":      "521722|0",
		"SELECT TIMESTAMPDIFF(MICROSECOND, '2024-01-01 00:00:00.5', '2024-01-01 00:00:01.25')":                                             "750000",
		"SELECT UNIX_TIMESTAMP('3001-01-18 23:59:59'), UNIX_TIMESTAMP('3001-01-19 00:00:00'), UNIX_TIMESTAMP('3001-01-19 00:00:00.5')":     "32536771199|0|0",
		"SELECT FROM_UNIXTIME(32536771199), FROM_UNIXTIME(32536771200) IS NULL":                                                            "3001-01-18 23:59:59|true",
		"SELECT CAST('838:59:59' AS TIME) + INTERVAL 1 SECOND IS NULL, CAST('-838:59:59' AS TIME) - INTERVAL 1 SECOND IS NULL":             "true|true",
		"SELECT CAST('838:00:00' AS TIME) + INTERVAL 59 MINUTE, DATE_ADD(CAST('10:00:00' AS TIME), INTERVAL 1 HOUR)":                       "838:59:00|11:00:00",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}

// A DOUBLE overflow names the operation, as MySQL's 1690 does.
func TestDoubleOverflowNamesOperation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT 1e308 * 10":     "DOUBLE value is out of range in '(1e308 * 10)'",
		"SELECT -1e308 - 1e308": "DOUBLE value is out of range in '(-(1e308) - 1e308)'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: no error", q)
			continue
		}
		if err.Error() != want {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}
