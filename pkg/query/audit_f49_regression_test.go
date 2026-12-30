package query

import (
	"fmt"
	"testing"
)

func TestRegressionF49(t *testing.T) {
	for i, pair := range [][2]string{{"9007199254740995", "9007199254740996"}, {"18446744073709551614", "18446744073709551615"}, {"9223372036854775808", "9223372036854775809"}, {"9223372036854775807", "9223372036854775808"}} {
		a, ok := decodeJSONForCompare(pair[0])
		if !ok {
			t.Fatal("decode left")
		}
		b, ok := decodeJSONForCompare(pair[1])
		if !ok {
			t.Fatal("decode right")
		}
		got, ordered := compareJSONValues(a, b)
		if !ordered {
			t.Fatal("not ordered")
		}
		fmt.Println("EXPECTED:", -1, "ACTUAL:", got)
		if got != -1 {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
