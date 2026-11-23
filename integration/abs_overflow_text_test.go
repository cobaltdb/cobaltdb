package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ABS of BIGINT's smallest value is MySQL 8.4's 1690 (it was the double
// 9.223372036854776e18), and 1690 messages name the expression as MySQL
// prints it (a BIGINT UNSIGNED overflow wrote the operands' values:
// '(0 - 1)' for cast(0 as unsigned) - 1).
func TestAbsOverflowAndExpressionText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT ABS(-9223372036854775808)":                 "BIGINT value is out of range in 'abs(-(9223372036854775808))'",
		"SELECT ABS(-9223372036854775807 - 1)":             "BIGINT value is out of range in 'abs((-(9223372036854775807) - 1))'",
		"SELECT ABS(CAST(-9223372036854775808 AS SIGNED))": "BIGINT value is out of range in 'abs(cast(-(9223372036854775808) as signed))'",
		"SELECT CAST(0 AS UNSIGNED) - 1":                   "BIGINT UNSIGNED value is out of range in '(cast(0 as unsigned) - 1)'",
		"SELECT CAST(2 AS UNSIGNED) * -3":                  "BIGINT UNSIGNED value is out of range in '(cast(2 as unsigned) * -(3))'",
	} {
		if _, err := db.Query(ctx, q); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT ABS(-9223372036854775807)"); got != "9223372036854775807" {
		t.Errorf("ABS(-max) = %s", got)
	}
}
