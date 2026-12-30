package cobaltdb

import (
	"fmt"
	"testing"
)

func TestRegressionF127(t *testing.T) {
	check := func(i int) (bool, string) {
		cfg := DefaultConfig()
		switch i {
		case 0:
			cfg.ReadOnly = false
		case 1:
			cfg.WALEnabled = new(bool)
		case 2:
			cfg.CacheSize = 17
		case 3:
			cfg.ReadOnly = true
		case 4:
			cfg.SyncMode = "off"
		}
		text := cfg.FormatDSN()
		got, e := ParseDSN(text)
		if e != nil {
			t.Fatal(e)
		}
		ok := *got.WALEnabled == *cfg.WALEnabled && got.CacheSize == cfg.CacheSize && got.ReadOnly == cfg.ReadOnly && got.SyncMode == cfg.SyncMode
		return ok, fmt.Sprintf("want wal=%v cache=%d readonly=%v sync=%s; got %v %d %v %s", *cfg.WALEnabled, cfg.CacheSize, cfg.ReadOnly, cfg.SyncMode, *got.WALEnabled, got.CacheSize, got.ReadOnly, got.SyncMode)
	}
	for i := 0; i < 5; i++ {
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
