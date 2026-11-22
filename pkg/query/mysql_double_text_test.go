package query

import (
	"math"
	"testing"
)

func TestMySQLDoubleText(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{1e20, "1e20"},
		{1.5e20, "1.5e20"},
		{-2.5e16, "-2.5e16"},
		{1e15, "1e15"},
		// Digits after the point keep the fixed form (MySQL 8.4).
		{1000000000000000.5, "1000000000000000.5"},
		{-3164748549134973.5, "-3164748549134973.5"},
		{1.2345678901234568e16, "1.2345678901234568e16"},
		{9.5e15, "9.5e15"},
		{18446744073709551615, "1.8446744073709552e19"},
		{999999999999999, "999999999999999"},
		{0.0000001, "0.0000001"},
		{2.5, "2.5"},
		{100, "100"},
		{math.Inf(1), "+Inf"},
	}
	for _, c := range cases {
		if got := MySQLDoubleText(c.in); got != c.want {
			t.Errorf("MySQLDoubleText(%v) = %q, want %q", c.in, got, c.want)
		}
	}
	if got := MySQLJSONDoubleText(100); got != "100.0" {
		t.Errorf("MySQLJSONDoubleText(100) = %q", got)
	}
	if got := MySQLJSONDoubleText(1e20); got != "1e20" {
		t.Errorf("MySQLJSONDoubleText(1e20) = %q", got)
	}
}

func TestBigIntegerLiteral(t *testing.T) {
	for raw, want := range map[string]bool{
		"100000000000000000000":  true,
		"-100000000000000000000": true,
		"9223372036854775808":    true,
		"9223372036854775807":    false,
		"-9223372036854775808":   false,
		"1e20":                   false,
		"1.5":                    false,
		"":                       false,
	} {
		if got := BigIntegerLiteral(raw); got != want {
			t.Errorf("BigIntegerLiteral(%q) = %v, want %v", raw, got, want)
		}
	}
}

// TestMySQLFloatText pins MySQL 8.4's text of FLOAT column values: six
// significant digits, laid out like a double.
func TestMySQLFloatText(t *testing.T) {
	for in, want := range map[float64]string{
		float64(float32(0.1)):           "0.1",
		123456792:                       "123457000",
		float64(float32(1.1754944e-38)): "1.17549e-38",
		float64(float32(3.4e38)):        "3.4e38",
		999999.5:                        "1000000",
		float64(float32(1e15)):          "1e15",
		float64(float32(1.5e-10)):       "0.00000000015",
		-2.5:                            "-2.5",
		0:                               "0",
	} {
		if got := MySQLFloatText(in); got != want {
			t.Errorf("MySQLFloatText(%v) = %q, want %q", in, got, want)
		}
	}
	if got := MySQLFloatStringText(float64(float32(1.25e-9))); got != "1.25e-9" {
		t.Errorf("MySQLFloatStringText(1.25e-9) = %q", got)
	}
}
