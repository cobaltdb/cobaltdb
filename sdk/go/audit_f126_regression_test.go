package cobaltdb

import (
	"fmt"
	"testing"
)

func TestRegressionF126(t *testing.T) {
	check := func(i int) (bool, string) {
		cfg := DefaultConfig()
		cfg.Database = []string{"data.db", "my data.db", "semi;colon.db", "a\"b.db"}[i]
		text := cfg.FormatDSN()
		got, e := ParseDSN(text)
		if e != nil {
			t.Fatal(e)
		}
		return got.Database == cfg.Database, fmt.Sprintf("want %q got %q DSN %q", cfg.Database, got.Database, text)
	}
	for i := 0; i < 4; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
