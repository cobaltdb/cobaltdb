package binlog

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestRegressionF37(t *testing.T) {
	check := func(i int) (string, string) {
		n := []int{255, 256, 257, 300}[i]
		c := ColumnSpec{Type: ColumnTypeVarchar, Metadata: []byte{255, 0}}
		var b bytes.Buffer
		err := encodeRowValue(&b, c, strings.Repeat("x", n))
		if i == 0 {
			if err != nil {
				t.Fatal(err)
			}
			v, _, e := decodeRowValue(b.Bytes(), c)
			if e != nil {
				t.Fatal(e)
			}
			return fmt.Sprint(len(v.(string))), "255"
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
