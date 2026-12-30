package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestRegressionF105(t *testing.T) {
	check := func(i int) (string, string) {
		m := NewMemory()
		cb, e := NewCompressedBackend(m, &CompressionConfig{Enabled: true, Level: CompressionLevelFast, MinRatio: 1})
		if e != nil {
			t.Fatal(e)
		}
		defer cb.Close()
		data := []byte("abc")
		if i >= 2 {
			data = bytes.Repeat([]byte("x"), 100)
		}
		if _, e := cb.WriteAt(data, 0); e != nil {
			t.Fatal(e)
		}
		size := len(data)
		if i == 1 || i == 2 {
			size++
		}
		buf := make([]byte, size)
		n, e := cb.ReadAt(buf, 0)
		good := n == len(data) && bytes.Equal(buf[:n], data)
		if size > len(data) {
			good = good && errors.Is(e, io.EOF)
		} else {
			good = good && e == nil
		}
		return fmt.Sprint(good), "true"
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
