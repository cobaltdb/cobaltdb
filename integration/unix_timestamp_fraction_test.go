package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// UNIX_TIMESTAMP keeps an argument's fraction rounded to six digits (a
// fraction of more than six digits dropped the whole fraction), reads a
// date-time number with a fraction (it was NULL) and is 0 for text that
// is no date-time (it was NULL), as in MySQL 8.4. Date functions read the
// date-time a text starts with when junk follows it ('2024-01-01x' was
// NULL), but not compact digits followed by junk.
func TestUnixTimestampFractionAndTruncatedDates(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ expr, want string }{
		{"UNIX_TIMESTAMP('2024-01-01 00:00:00.123456789')", "1704067200.123457"},
		{"UNIX_TIMESTAMP('2024-01-01 00:00:00.9999996')", "1.704067201e+09"}, // 1704067201.000000 on the wire
		{"UNIX_TIMESTAMP(20240101000000.25)", "1.70406720025e+09"},
		{"UNIX_TIMESTAMP('x')", "0"},
		{"UNIX_TIMESTAMP('2024-13-01')", "0"},
		{"UNIX_TIMESTAMP(NULL)", "NULL"},
		{"UNIX_TIMESTAMP('2024-01-01x.5')", "1704067200"},
		{"DATE('2024-01-01 12:00:00x')", "2024-01-01"},
		{"DATE('2024-01-01x')", "2024-01-01"},
		{"TIMESTAMP('2024-01-01 12:3x')", "2024-01-01 12:03:00"},
		{"YEAR('2024-01-01 12:00:00x')", "2024"},
		{"DAY('2024-01-02junk')", "2"},
		{"DATE('2024-01-01 25:00:00')", "NULL"},
		{"DATE('20240101x')", "NULL"},
		{"DAYOFMONTH('2024-02-30x')", "NULL"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+c.expr); got != c.want {
			t.Errorf("%s = %s, want %s", c.expr, got, c.want)
		}
	}
}
