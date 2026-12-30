package storage

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF45(t *testing.T) {
	for i, n := range []int{PageSize, PageSize + 1, 0, PageSize * 2} {
		mem := NewMemory()
		cb, e := NewCompressedBackend(mem, &CompressionConfig{Enabled: false})
		if e != nil {
			t.Fatal(e)
		}
		data := bytes.Repeat([]byte{7}, n)
		got, err := cb.WriteAt(data, 0)
		safe := err == nil && got == n && bytes.Equal(mem.Data(), data)
		cb.Close()
		fmt.Println("EXPECTED:", true, "ACTUAL:", safe, "ERROR:", err)
		if !safe {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
