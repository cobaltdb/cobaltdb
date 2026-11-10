package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CAST AS UNSIGNED of a negative integer is its 64-bit two's complement and
// CAST AS SIGNED of a value past BIGINT wraps back, as in MySQL; integer
// literals from 2^63 to 2^64-1 are BIGINT UNSIGNED, and arithmetic and
// comparisons with such values are exact (they went through float64).
func TestUnsignedCastsMatchMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, c := range []struct{ sql, want string }{
		{`SELECT CAST(-5 AS UNSIGNED), CAST(-5 AS UNSIGNED) > 0, CAST(18446744073709551615 AS UNSIGNED)`, "18446744073709551611|true|18446744073709551615"},
		{`SELECT CAST(-1 AS UNSIGNED) + 0, CAST(-1 AS UNSIGNED) - 1, 18446744073709551615 + 0`, "18446744073709551615|18446744073709551614|18446744073709551615"},
		{`SELECT CAST(18446744073709551615 AS SIGNED), CAST(-5 AS SIGNED), CAST(5.7 AS UNSIGNED)`, "-1|-5|6"},
		{`SELECT CAST(-2 AS UNSIGNED) < CAST(-1 AS UNSIGNED), CAST(-1 AS UNSIGNED) = 18446744073709551615`, "true|true"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, `SELECT CAST(-1 AS UNSIGNED) + 1`); err == nil {
		t.Error("CAST(-1 AS UNSIGNED) + 1: want BIGINT UNSIGNED out of range")
	}
}
