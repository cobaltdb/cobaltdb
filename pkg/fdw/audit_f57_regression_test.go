package fdw

import (
	"fmt"
	"io"
	"os"
	"testing"
)

func TestRegressionF57(t *testing.T) {
	for i := 0; i < 4; i++ {
		path := t.TempDir() + "/data.csv"
		if e := os.WriteFile(path, []byte("id\n1\n2\n"), 0600); e != nil {
			t.Fatal(e)
		}
		w := &CSVWrapper{}
		if e := w.Open(map[string]string{"file": path}); e != nil {
			t.Fatal(e)
		}
		c, e := w.OpenScan("t", ScanOptions{})
		if e != nil {
			t.Fatal(e)
		}
		if i != 2 {
			if _, e = c.Next(); e != nil {
				t.Fatal("control setup", e)
			}
		}
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() { <-release; _, e := c.Next(); done <- e }()
		if i > 0 {
			if e = c.Close(); e != nil {
				t.Fatal(e)
			}
		}
		if i == 3 {
			if e = c.Close(); e != nil {
				t.Fatal(e)
			}
		}
		close(release)
		e = <-done
		c.Close()
		w.Close()
		got := e == nil
		if i > 0 {
			got = e == io.EOF
		}
		fmt.Println("EXPECTED:", true, "ACTUAL:", got)
		if !got {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
