package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A fifth differential run against MySQL 8.4 (dates and numbers):
// DATETIME(3) stored '00.5' as given (MySQL: '00.500', and a DATETIME
// rounds the fraction away), FROM_UNIXTIME used the server's local zone
// while UNIX_TIMESTAMP and @@system_time_zone are UTC, MICROSECOND,
// WEEKOFYEAR and OCTET_LENGTH were unknown, and 1e308 * 10 returned an
// infinity instead of MySQL's out-of-range error.
func TestMySQLDatetimeAndNumberForms(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tt (id INT PRIMARY KEY, dt DATETIME, dt3 DATETIME(3), ts6 TIMESTAMP(6) NULL)")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES (1, '2024-01-01 10:00:00.5', '2024-01-01 00:00:00.5', '2024-01-01T01:02:03.1234567')")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES (2, '2024-01-01 10:00:59.7', '2024-01-01 00:00:00', NULL)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT dt, dt3, ts6 FROM tt ORDER BY id",
			"2024-01-01 10:00:01|2024-01-01 00:00:00.500|2024-01-01 01:02:03.123457;2024-01-01 10:01:00|2024-01-01 00:00:00.000|NULL"},
		{"SELECT MICROSECOND(dt3), WEEKOFYEAR('2024-03-17'), OCTET_LENGTH('é') FROM tt WHERE id = 1", "500000|11|2"},
		{"SELECT FROM_UNIXTIME(1704067200), FROM_UNIXTIME(UNIX_TIMESTAMP('2024-05-06 07:08:09'))", "2024-01-01 00:00:00|2024-05-06 07:08:09"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s\n got  %q\n want %q", tc.sql, got, tc.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT 1e308 * 10"); !strings.Contains(got, "out of range") {
		t.Errorf("1e308 * 10 = %q, want an out-of-range error", got)
	}
}
