package catalog

import (
	"math"
	"math/big"
	"strings"
	"testing"
)

// TestScalarIntArithmeticDoesNotWrapOnOverflow pins that addValues,
// subtractValues and multiplyValues never wrap around on int64 overflow:
// they used to return MaxInt64 * 2 = -2 and MinInt64 - 1 = MaxInt64. Integer
// operands now fail with MySQL's 1690 "BIGINT value is out of range" (they
// fell back to an inexact float64 before); whole float64 operands (DOUBLE
// values) still produce the float result.
//
// The int64 domain is kept for the non-overflowing case on purpose: float64
// only represents integers exactly up to 2^53, so the controls below guard
// against a fix that simply routes every operand through float64.
func TestScalarIntArithmeticDoesNotWrapOnOverflow(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   func(a, b interface{}) (interface{}, error)
		a, b int64
	}{
		{"add_overflow", addValues, math.MaxInt64, 1},
		{"mul_overflow", multiplyValues, math.MaxInt64, 2},
		{"sub_overflow", subtractValues, math.MinInt64, 1},
	} {
		v, err := tc.op(tc.a, tc.b)
		if err == nil || !strings.Contains(err.Error(), "BIGINT value is out of range") {
			t.Errorf("%s = %v, %v; want a BIGINT out of range error", tc.name, v, err)
		}
	}
	// Whole float64 operands overflow into the float result.
	if v, err := multiplyValues(float64(1e15), float64(1e15)); err != nil || v != 1e30 {
		t.Errorf("1e15 * 1e15 = %v, %v; want 1e+30", v, err)
	}

	// Controls: in-range integer arithmetic must stay EXACT int64, well above
	// the 2^53 boundary where float64 would start losing integers.
	exactCases := []struct {
		name string
		got  interface{}
		want int64
	}{
		{"add_exact_above_2pow53", mustAdd(t, 9007199254740993, 1), 9007199254740994},
		{"mul_exact_above_2pow53", mustMul(t, 9007199254740993, 2), 18014398509481986},
		{"sub_exact_above_2pow53", mustSub(t, 9007199254740993, 1), 9007199254740992},
		// Boundary: one below MaxInt64 must NOT be treated as overflow.
		{"add_maxint64_boundary", mustAdd(t, math.MaxInt64-1, 1), math.MaxInt64},
		{"add_zero", mustAdd(t, math.MaxInt64, 0), math.MaxInt64},
		{"mul_zero", mustMul(t, math.MaxInt64, 0), 0},
		{"mul_one", mustMul(t, math.MinInt64, 1), math.MinInt64},
		{"add_mixed_signs", mustAdd(t, -5, 3), -2},
		{"add_both_negative", mustAdd(t, -5, -3), -8},
		{"sub_negative_minuend", mustSub(t, -5, 3), -8},
		{"mul_negative_operands", mustMul(t, -5, -3), 15},
	}
	for _, tc := range exactCases {
		if got, ok := tc.got.(int64); !ok || got != tc.want {
			t.Errorf("%s = %v (%T), want exact int64 %d", tc.name, tc.got, tc.got, tc.want)
		}
	}
}

// TestInt64CheckedHelpers uses math/big as an independent oracle: each helper
// must report "representable" exactly when the true result fits in int64, and
// when it does, must return that exact value.
func TestInt64CheckedHelpers(t *testing.T) {
	operands := []int64{
		math.MinInt64, math.MinInt64 + 1, -1 << 40, -5, -3, -1, 0, 1, 5,
		1 << 40, math.MaxInt64 - 1, math.MaxInt64,
	}
	bigOf := func(v int64) *big.Int { return big.NewInt(v) }
	fitsInt64 := func(v *big.Int) bool { return v.IsInt64() }

	for _, a := range operands {
		for _, b := range operands {
			wantSum := big.NewInt(0).Add(bigOf(a), bigOf(b))
			if got, ok := int64AddChecked(a, b); ok != fitsInt64(wantSum) ||
				(ok && got != a+b) {
				t.Errorf("int64AddChecked(%d,%d) = (%d,%v), want (%d,%v)", a, b, got, ok, a+b, fitsInt64(wantSum))
			}

			wantDiff := big.NewInt(0).Sub(bigOf(a), bigOf(b))
			if got, ok := int64SubChecked(a, b); ok != fitsInt64(wantDiff) ||
				(ok && got != a-b) {
				t.Errorf("int64SubChecked(%d,%d) = (%d,%v), want (%d,%v)", a, b, got, ok, a-b, fitsInt64(wantDiff))
			}

			wantProd := big.NewInt(0).Mul(bigOf(a), bigOf(b))
			if got, ok := int64MulChecked(a, b); ok != fitsInt64(wantProd) ||
				(ok && got != a*b) {
				t.Errorf("int64MulChecked(%d,%d) = (%d,%v), want (%d,%v)", a, b, got, ok, a*b, fitsInt64(wantProd))
			}
		}
	}
}

func mustAdd(t *testing.T, a, b int64) interface{} {
	t.Helper()
	v, err := addValues(a, b)
	if err != nil {
		t.Fatalf("addValues(%d,%d): %v", a, b, err)
	}
	return v
}

func mustSub(t *testing.T, a, b int64) interface{} {
	t.Helper()
	v, err := subtractValues(a, b)
	if err != nil {
		t.Fatalf("subtractValues(%d,%d): %v", a, b, err)
	}
	return v
}

func mustMul(t *testing.T, a, b int64) interface{} {
	t.Helper()
	v, err := multiplyValues(a, b)
	if err != nil {
		t.Fatalf("multiplyValues(%d,%d): %v", a, b, err)
	}
	return v
}
