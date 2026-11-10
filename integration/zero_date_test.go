package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Zero dates ('0000-00-00 00:00:00', stored without strict mode; WordPress
// drafts, Leantime milestones) have parts as in MySQL: YEAR/MONTH/DAY are
// 0, DATE() is '0000-00-00', DATE_FORMAT writes numeric specifiers ('%Y,%m,%e'
// is '0000,00,0') and is NULL for calendar ones, UNIX_TIMESTAMP is 0; they
// were all NULL. A DATE/DATETIME/TIME column in arithmetic is its number
// (d + 0 is 20240305101112); it failed with "cannot add non-numeric values".
func TestZeroDatesAndTemporalNumbers(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE z (id INT PRIMARY KEY, d DATETIME, e DATE, t TIME)",
		"INSERT INTO z VALUES (1, '0000-00-00 00:00:00', '0000-00-00', '10:11:12'), (2, '2024-03-05 10:11:12', '2024-03-05', '-01:02:03')",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT DATE_FORMAT(d, '%Y,%m,%e'), DATE_FORMAT(e, '%Y-%m-%d %H:%i'), DATE_FORMAT(d, '%W') FROM z WHERE id = 1", "0000,00,0|0000-00-00 00:00|NULL"},
		{"SELECT YEAR(d), MONTH(d), DAY(d), DATE(d), UNIX_TIMESTAMP(d), DAYOFWEEK(d) FROM z WHERE id = 1", "0|0|0|0000-00-00|0|NULL"},
		{"SELECT d + 0, e + 0, t + 0, e - 20240000 FROM z WHERE id = 2", "20240305101112|20240305|-10203|305"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
