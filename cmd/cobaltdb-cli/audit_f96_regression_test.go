package main

import (
	"fmt"
	"testing"
)

func TestRegressionF96(t *testing.T) {
	check := func(i int) (string, string) {
		sql := []string{"SELECT 1", "/* comment */ SELECT 1", "-- comment\nSELECT 1", "# comment\nSHOW TABLES", "/* transaction */ BEGIN", "DESC\tt"}[i]
		got := isQuery(sql)
		if i == 4 {
			got = isRestoreTransactionControl(sql)
		}
		return fmt.Sprint(got), "true"
	}
	for i := 0; i < 6; i++ {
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
