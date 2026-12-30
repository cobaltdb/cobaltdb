package binlog

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF36(t *testing.T) {
	check := func(i int) (string, string) {
		n := []int64{2147483647, 2147483648, -2147483649, 9223372036854775807}[i]
		var b bytes.Buffer
		err := encodeRowValue(&b, ColumnSpec{Type: ColumnTypeLong}, n)
		if i == 0 {
			if err != nil {
				t.Fatal(err)
			}
			return fmt.Sprint(b.Len()), "4"
		}
		return fmt.Sprint(err != nil && b.Len() == 0), "true"
	}
	for i := 0; i < 4; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
