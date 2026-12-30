package catalog

import (
	"math"
	"testing"
)

func TestLiteralConversionRegression(t *testing.T) {
	for _, x := range []float64{math.NaN(), -float64(math.MinInt)} {
		if _, ok := toInt(x); ok {
			t.Errorf("converted %v to int", x)
		}
	}
	s := "001"
	if v, err := valueToLiteral(StringBox{ptr: &s}).Evaluate(nil); err != nil || v != s {
		t.Errorf("boxed text = %#v, %v", v, err)
	}
	if v, err := valueToExpr(uint64(math.MaxUint64)).Evaluate(nil); err != nil || v != uint64(math.MaxUint64) {
		t.Errorf("unsigned = %#v, %v", v, err)
	}
}
