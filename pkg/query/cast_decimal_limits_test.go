package query

import (
	"strings"
	"testing"
)

// TestCastDecimalLimits pins MySQL's checks of CAST/CONVERT to
// DECIMAL(M,D): a scale past 30 (1425, naming the expression), a precision
// past 65 (1426) and a scale past the precision (1427) are refused at
// parse time; CAST(1/3 AS DECIMAL(40,35)) returned 0.
func TestCastDecimalLimits(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT CAST(1/3 AS DECIMAL(40,35))":  "Too big scale 35 specified for column '1/3'. Maximum is 30.",
		"SELECT CAST(1 AS DECIMAL(70,2))":     "Too-big precision 70 specified for '1'. Maximum is 65.",
		"SELECT CAST(1 AS DECIMAL(5,6))":      "M must be >= D (column '')",
		"SELECT CONVERT(1/3, DECIMAL(40,31))": "Too big scale 31 specified for column '1/3'",
	} {
		if _, err := Parse(sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", sql, err, want)
		}
	}
	if _, err := Parse("SELECT CAST(1/3 AS DECIMAL(40,30)), CAST(x AS DECIMAL(65,30)) FROM t"); err != nil {
		t.Errorf("valid DECIMAL casts refused: %v", err)
	}
}
