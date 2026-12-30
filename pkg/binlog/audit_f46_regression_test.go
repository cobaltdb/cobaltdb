package binlog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRegressionF46(t *testing.T) {
	for i := 0; i < 4; i++ {
		dir := t.TempDir()
		path := filepath.Join(dir, "binlog.000001")
		var before []byte
		if i > 0 {
			ready := make(chan error, 1)
			go func() {
				w, e := OpenWriter(Config{Dir: dir})
				if e == nil {
					_, e = w.WriteQuery("db", "CREATE TABLE preserved (id INT)", time.Unix(1, 0))
					ce := w.Close()
					if e == nil {
						e = ce
					}
				}
				ready <- e
			}()
			if e := <-ready; e != nil {
				t.Fatal(e)
			}
			var e error
			before, e = os.ReadFile(path)
			if e != nil {
				t.Fatal(e)
			}
			switch i {
			case 1:
				if e = os.Remove(filepath.Join(dir, "binlog.index")); e != nil {
					t.Fatal(e)
				}
			case 2:
				if e = os.WriteFile(filepath.Join(dir, "binlog.index"), nil, 0600); e != nil {
					t.Fatal(e)
				}
			case 3:
				path = filepath.Join(dir, "binlog.000002")
				if e = os.WriteFile(path, before, 0600); e != nil {
					t.Fatal(e)
				}
			}
		}
		w, e := OpenWriter(Config{Dir: dir})
		if w != nil {
			if ce := w.Close(); ce != nil {
				t.Fatal(ce)
			}
		}
		safe := e == nil
		if i > 0 {
			after, re := os.ReadFile(path)
			if re != nil {
				t.Fatal(re)
			}
			safe = e != nil && bytes.Equal(before, after)
		}
		fmt.Println("EXPECTED:", true, "ACTUAL:", safe, "ERROR:", e)
		if !safe {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
