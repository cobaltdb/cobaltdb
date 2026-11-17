package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCastDecimalClampsToRange pins MySQL 8.4's CAST(x AS DECIMAL(p,s)) of
// a value past the type's range: it is the largest value of the type
// (999.9 for DECIMAL(4,1), 9999999999 for plain DECIMAL); the value came
// back unclamped (99999.0).
func TestCastDecimalClampsToRange(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ q, want string }{
		{"SELECT CAST(CAST(99999 AS DECIMAL(4,1)) AS CHAR), CAST(CAST(-99999 AS DECIMAL(4,1)) AS CHAR), CAST(CAST(12345678901 AS DECIMAL) AS CHAR)", "999.9|-999.9|9999999999"},
		{"SELECT CAST(CAST(999.96 AS DECIMAL(4,1)) AS CHAR), CAST(CAST('123456' AS DECIMAL(5,2)) AS CHAR), CAST(CAST(1.5 AS DECIMAL(2,2)) AS CHAR)", "999.9|999.99|0.99"},
		{"SELECT CAST(CONVERT(123456, DECIMAL(3,0)) AS CHAR), CAST(CAST(12345678901234567890 AS DECIMAL(5,0)) AS CHAR), CAST(CAST(12.345 AS DECIMAL(10,2)) AS CHAR)", "999|99999|12.35"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
