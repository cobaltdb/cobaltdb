package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCastAsYear pins CAST(x AS YEAR) to MySQL 8.4's results: it returned
// its argument unchanged (CAST(24 AS YEAR) was 24, CAST('abc' AS YEAR)
// 'abc'). Numbers round and map two-digit years, strings read their
// leading integer ('0' is 2000), dates give their year, and anything
// outside 1901..2155 is NULL.
func TestCastAsYear(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	checks := []struct{ sql, want string }{
		{"SELECT CAST(24 AS YEAR), CAST('24' AS YEAR), CAST(70 AS YEAR), CAST('0' AS YEAR), CAST('00' AS YEAR), CAST(0 AS YEAR)",
			"2024|2024|1970|2000|2000|0"},
		{"SELECT CAST(1800 AS YEAR), CAST(2024.6 AS YEAR), CAST('2024-05-01' AS YEAR), CAST(DATE '2024-05-01' AS YEAR)",
			"NULL|2025|2024|2024"},
		{"SELECT CAST('abc' AS YEAR), CAST(99.5 AS YEAR), CAST(-1 AS YEAR), CAST(NULL AS YEAR)", "NULL|NULL|NULL|NULL"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE cy (d DATETIME)")
	mustExec(t, db, ctx, "INSERT INTO cy VALUES ('1999-12-31 23:59:59')")
	if got := rowsToStr(t, db, ctx, "SELECT CAST(d AS YEAR) FROM cy"); got != "1999" {
		t.Errorf("CAST(datetime column AS YEAR) = %s, want 1999", got)
	}
}
