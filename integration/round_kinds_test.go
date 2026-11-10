package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ROUND of a DOUBLE value rounds half to even, as MySQL's rint does, while
// an exact (DECIMAL, integer) value rounds half away from zero; integers
// rounded to tens stay integers; integer division is DECIMAL text with
// scale 4 in string functions (CONCAT(10/4) is '2.5000').
func TestRoundFollowsValueKind(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE r (id INT PRIMARY KEY, f DOUBLE, d DECIMAL(6,2), i INT)",
		"INSERT INTO r VALUES (1, 2.5, 2.50, 2), (2, 3.5, 3.50, -2), (3, 0.125, 0.13, 7)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT ROUND(f), ROUND(d), ROUND(f, 2), ROUND(i, -1) FROM r ORDER BY id", "2|3|2.5|0;4|4|3.5|0;0|0|0.12|10"},
		{"SELECT ROUND(2.5e0), ROUND(2.5), ROUND(0.125e0, 2), ROUND(0.125, 2), ROUND(SQRT(6.25)), ROUND(25e0, -1)", "2|3|0.12|0.13|2|20"},
		{"SELECT CONCAT(10/4), QUOTE(7/2)", "2.5000|'3.5000'"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
