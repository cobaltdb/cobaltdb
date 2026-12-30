package binlog

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF35(t *testing.T) {
	check := func(i int) (string, string) {
		width := []byte{4, 1, 2, 3}[i]
		c := ColumnSpec{Type: ColumnTypeBlob, Metadata: []byte{width}}
		value := []byte("abc")
		var b bytes.Buffer
		if err := encodeRowValue(&b, c, value); err != nil {
			t.Fatal(err)
		}
		v, n, err := decodeRowValue(b.Bytes(), c)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%X/%d", v, n), fmt.Sprintf("%X/%d", value, b.Len())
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
