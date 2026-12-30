package engine

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestRowConversionRegression(t *testing.T) {
	u := "18446744073709551615"
	r := NewRows([]string{"b", "s", "u", "i", "d", "f"}, [][]any{{int(1), (*string)(nil), &u, uint16(42), query.Decimal("12345678901234567.89"), float32(0.1)}})
	defer r.Close()
	if !r.Next() {
		t.Fatal("missing row")
	}
	var b bool
	s := "old"
	var n uint64
	var i, d, f []byte
	if err := r.Scan(&b, &s, &n, &i, &d, &f); err != nil {
		t.Fatal(err)
	}
	if !b || s != "" || n != ^uint64(0) || string(i) != "42" || string(d) != "12345678901234567.89" || string(f) != "0.1" {
		t.Errorf("got %t %q %d %s %s %s", b, s, n, i, d, f)
	}
}
