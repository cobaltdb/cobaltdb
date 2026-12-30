package fdw

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestRegressionF82(t *testing.T) {
	check := func(i int) (string, string) {
		p := filepath.Join(t.TempDir(), "g.csv")
		if e := os.WriteFile(p, []byte("v\n1\n"), 0600); e != nil {
			t.Fatal(e)
		}
		w := &CSVWrapper{}
		if e := w.Open(map[string]string{"file": p, "max_bytes": "6"}); e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		c, e := w.OpenScan("t", ScanOptions{})
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		suffix := "2\n"
		if i == 1 {
			suffix = "234\n"
		}
		if i == 2 {
			suffix = ""
		}
		if i == 3 {
			suffix = "2\n3\n"
		}
		f, e := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		_, e = f.WriteString(suffix)
		ce := f.Close()
		if e != nil || ce != nil {
			t.Fatal(e, ce)
		}
		var end error
		for j := 0; j < 10; j++ {
			_, end = c.Next()
			if end != nil {
				break
			}
		}
		got := end != nil && end != io.EOF
		want := i == 1 || i == 3
		return fmt.Sprint(got), fmt.Sprint(want)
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
