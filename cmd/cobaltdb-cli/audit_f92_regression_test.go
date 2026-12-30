package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestRegressionF92(t *testing.T) {
	check := func(i int) (string, string) {
		db := openMemDB(t)
		defer db.Close()
		if _, e := db.Exec(context.Background(), "CREATE TABLE t(id INT)"); e != nil {
			t.Fatal(e)
		}
		p := filepath.Join(t.TempDir(), "out")
		if e := os.WriteFile(p, []byte("original"), 0600); e != nil {
			t.Fatal(e)
		}
		format := []string{"csv", "yaml", "xml", ""}[i]
		e := exportTable(db, "t", p, format)
		good := e == nil
		if i > 0 {
			b, re := os.ReadFile(p)
			if re != nil {
				t.Fatal(re)
			}
			good = e != nil && string(b) == "original"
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
