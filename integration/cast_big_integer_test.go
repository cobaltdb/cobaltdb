package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCastBigIntegersExact pins CAST AS SIGNED/UNSIGNED of values past
// 2^53 to MySQL 8.4's exact results: every integer went through a
// float64, so CAST(9007199254740993 AS SIGNED) was ...992, a BIGINT
// column or a JSON id lost its last digits, CAST(9223372036854775807 AS
// SIGNED) overflowed to the minimum, and out-of-range DECIMALs and
// strings were not clamped as MySQL clamps them.
func TestCastBigIntegersExact(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cb (id BIGINT, u BIGINT UNSIGNED, j JSON, d DECIMAL(25,1))")
	mustExec(t, db, ctx, `INSERT INTO cb VALUES (9007199254740993, 18446744073709551613, '{"id": 9007199254740993}', 123456789012345678901.5)`)
	for _, c := range []struct{ q, want string }{
		{"SELECT CAST(9007199254740993 AS SIGNED), CAST(9223372036854775807 AS SIGNED), CAST(-9007199254740993 AS SIGNED), CAST(9007199254740993 AS UNSIGNED)",
			"9007199254740993|9223372036854775807|-9007199254740993|9007199254740993"},
		{"SELECT CAST(CAST(9007199254740993 AS DECIMAL(20,0)) AS SIGNED), CAST(9007199254740993.4 AS UNSIGNED), CAST(12345678901234567.5 AS SIGNED)",
			"9007199254740993|9007199254740993|12345678901234568"},
		{"SELECT CAST(99999999999999999999 AS SIGNED), CAST(-99999999999999999999 AS UNSIGNED), CAST(9223372036854775808.0 AS SIGNED), CAST(-1.5 AS UNSIGNED)",
			"9223372036854775807|9223372036854775808|9223372036854775807|18446744073709551614"},
		{"SELECT CAST('18446744073709551615' AS UNSIGNED), CAST('18446744073709551615' AS SIGNED), CAST('-9223372036854775809' AS SIGNED), CAST('99999999999999999999' AS SIGNED)",
			"18446744073709551615|-1|-9223372036854775808|-1"},
		{"SELECT CAST(id AS SIGNED), CAST(id AS UNSIGNED), CAST(u AS SIGNED), CAST(j->'$.id' AS UNSIGNED), CAST(d AS SIGNED), CAST(d AS UNSIGNED) FROM cb",
			"9007199254740993|9007199254740993|-3|9007199254740993|9223372036854775807|18446744073709551615"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}

// TestBigIntegerFunctionsExact pins functions and aggregates of BIGINT
// values past 2^53, which went through a float64: AVG, BIT_OR/BIT_XOR,
// b / 1, TRUNCATE(b, -2) (printed 9.0071992547409e15) and FORMAT(b, 0)
// lost their last digits.
func TestBigIntegerFunctionsExact(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE bf (id INT PRIMARY KEY, b BIGINT, u BIGINT UNSIGNED)")
	mustExec(t, db, ctx, "INSERT INTO bf VALUES (1, 9007199254740993, 18446744073709551613), (2, 9007199254740995, 9223372036854775809), (3, 9007199254740993, 9223372036854775807)")
	for _, c := range []struct{ q, want string }{
		{"SELECT AVG(b), BIT_OR(b), BIT_XOR(u) FROM bf", "9007199254740993.6667|9007199254740995|3"},
		{"SELECT b / 1, TRUNCATE(b, -2), FORMAT(b, 0), FORMAT(b, 2) FROM bf WHERE id = 1",
			"9007199254740993|9007199254740900|9,007,199,254,740,993|9,007,199,254,740,993.00"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
