package storage

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF106(t *testing.T) {
	check := func(i int) (string, string) {
		m := NewMemoryWithLimit(16)
		defer m.Close()
		data := bytes.Repeat([]byte("x"), 8)
		if i == 1 {
			data = bytes.Repeat([]byte("x"), 17)
		}
		if i == 2 {
			data = bytes.Repeat([]byte("x"), 16)
		}
		if i == 3 {
			m.WriteAt([]byte("keep"), 0)
			data = bytes.Repeat([]byte("x"), 17)
		}
		m.LoadFromData(data)
		good := m.Size() <= 16
		if i == 0 || i == 2 {
			good = good && bytes.Equal(m.Data(), data)
		}
		if i == 3 {
			good = good && string(m.Data()) == "keep"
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
	m := NewMemoryWithLimit(2)
	if err := m.LoadFromData([]byte("abc")); err == nil {
		t.Fatal("oversized load must report error")
	}
	if err := m.LoadFromData([]byte("ab")); err != nil {
		t.Fatal(err)
	}
	fmt.Println("FIX VERIFIED")
}
