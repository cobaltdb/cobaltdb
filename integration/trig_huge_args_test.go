package integration

import "testing"

// SIN/COS/TAN/COT of huge arguments are correctly rounded as glibc (MySQL's
// libm) gives them: Go's math.Cos was a few units in the last place off
// (COS(-9223372036854775808) was 0.0118000765128003).
func TestTrigOfHugeArguments(t *testing.T) {
	db, ctx := p2db(t)
	want := "0.011800076512800236|-0.4875060250875107|-0.5131937377869703|-0.5583496378112418|0.7035075643976418|-0.8178819121159085"
	got := rowsToStr(t, db, ctx, "SELECT COS(-9223372036854775808), SIN(1e10), COS(1e15), TAN(1e10), COT(1e300), SIN(1e300)")
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
