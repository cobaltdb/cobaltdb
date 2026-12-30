package main

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestRegressionF95(t *testing.T) {
	check := func(i int) (string, string) {
		src := openMemDB(t)
		defer src.Close()
		dst := openMemDB(t)
		defer dst.Close()
		ctx := context.Background()
		if _, e := src.Exec(ctx, "CREATE TABLE t(id INT PRIMARY KEY,v TEXT)"); e != nil {
			t.Fatal(e)
		}
		value := []string{"plain", "first\n-- second\nlast", "first\n  -- second\nlast", "-- first\n-- second"}[i]
		if _, e := src.Exec(ctx, "INSERT INTO t VALUES(1,?)", value); e != nil {
			t.Fatal(e)
		}
		p := filepath.Join(t.TempDir(), "dump.sql")
		if e := dumpDatabase(src, p); e != nil {
			t.Fatal(e)
		}
		if e := restoreDatabase(dst, p); e != nil {
			t.Fatal(e)
		}
		var got string
		if e := dst.QueryRow(ctx, "SELECT v FROM t").Scan(&got); e != nil {
			t.Fatal(e)
		}
		fmt.Printf("VALUE EXPECTED: %q ACTUAL: %q\n", value, got)
		return fmt.Sprint(value == got), "true"
	}
	for i := 0; i < 4; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Error("PROBLEM CONFIRMED")
		}
	}
	if !t.Failed() {
		fmt.Println("FIX VERIFIED")
	}
}
