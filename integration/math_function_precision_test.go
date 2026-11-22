package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMathFunctionsMatchMySQL pins MySQL 8.4's (glibc's) results for the
// transcendental functions, which Go's math package missed by a unit in
// the last place for a good share of arguments (TAN(1) was
// 1.557407724654902, EXP(0.251441) 1.2858770310809555), and ATAN of a huge
// argument, which the refinement must not break.
func TestMathFunctionsMatchMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT EXP(0.251441), LN(0.437648), LOG10(0.251441), LOG2(0.99129)":                "1.2858770310809553|-0.8263403446758936|-0.5995639047648229|-0.012620918043182229",
		"SELECT ATAN(-0.868942), ASIN(0.99129), ACOS(0.20784), ATAN2(-0.524071, 0.7)":       "-0.7153886017742825|1.4387154919476135|1.3614301084180225|-0.6426511961505913",
		"SELECT POW(0.524071, 1.5), POW(2, -0.524071), TAN(1), COT(1)":                      "0.37938939971065333|0.6954067616470867|1.5574077246549023|0.6420926159343306",
		"SELECT SIN(10), COS(100), LOG10(1000), LOG2(8), POW(2, 10), EXP(1)":                "-0.5440211108893698|0.8623188722876839|3|3|1024|2.718281828459045",
		"SELECT ATAN(1e30), ATAN2(-1.3, 1.747611132467219e-23), ATAN(7.043785813516692e19)": "1.5707963267948966|-1.5707963267948966|1.5707963267948966",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// A negative base to a fractional power is out of range (1690), as
	// in MySQL; it was NULL.
	rows, err := db.Query(ctx, "SELECT POW(-0.5, 1.5)")
	if err == nil {
		for rows.Next() {
		}
		_ = rows.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Errorf("POW(-0.5, 1.5): want an out-of-range error, got %v", err)
	}
}
