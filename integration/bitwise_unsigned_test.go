package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBitwiseOperatorsAreUnsigned pins MySQL's bit operators: they work on
// 64-bit unsigned integers and return BIGINT UNSIGNED, a shift by 64 or a
// negative amount is 0, and a string reads as its leading number. Results
// were signed (-1 | 0 was -1, 1 << 63 negative, 1 << 63 >> 60 was -8) and
// '3x' | 0 failed. Expected values are MySQL 8.4's.
func TestBitwiseOperatorsAreUnsigned(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	runCases(t, db, context.Background(), []struct{ name, sql, want string }{
		{"not", "SELECT ~5", "18446744073709551610"},
		{"or", "SELECT -1 | 0", "18446744073709551615"},
		{"shift 63", "SELECT 1 << 63, 1 << 63 >> 60, 1 << 64", "9223372036854775808|8|0"},
		{"negative shift", "SELECT 1 << -1, 8 >> -1", "0|0"},
		{"mask", "SELECT -1 & 255, 5 & 3", "255|1"},
		{"rounding and text", "SELECT 1.5 | 0, -1.5 | 0, '3x' | 0", "2|18446744073709551614|3"},
	})
}
