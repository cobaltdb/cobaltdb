package main

import (
	"runtime/debug"
	"testing"
)

func TestParseMemoryLimit(t *testing.T) {
	for in, want := range map[string]int64{
		"0": 0, "2G": 2 << 30, "512M": 512 << 20, "512 MiB": 512 << 20, "1gib": 1 << 30,
		"1T": 1 << 40, "100000000": 100000000, "65536K": 64 << 20, "268435456B": 256 << 20,
	} {
		got, err := parseMemoryLimit(in)
		if err != nil || got != want {
			t.Errorf("parseMemoryLimit(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "x", "-1G", "1.5G", "10M", "9999999999T", "2 GB"} {
		if n, err := parseMemoryLimit(in); err == nil {
			t.Errorf("parseMemoryLimit(%q) = %d, want an error", in, n)
		}
	}
}

// [server] memory_limit is read and checked by the strict config loader,
// and applying it sets the runtime's soft memory limit.
func TestConfigMemoryLimit(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[server]\nmemory_limit = \"1G\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cv.MemoryLimit != 1<<30 {
		t.Fatalf("memory_limit = %d", cv.MemoryLimit)
	}
	if _, err := loadConfigFile(writeConfig(t, "[server]\nmemory_limit = lots\n")); err == nil {
		t.Fatal("an unreadable memory_limit was accepted")
	}
	old := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(old)
	applyMemoryLimit(cv.MemoryLimit)
	if got := debug.SetMemoryLimit(-1); got != 1<<30 {
		t.Fatalf("runtime memory limit %d after applying 1G", got)
	}
	applyMemoryLimit(0)
	if got := debug.SetMemoryLimit(-1); got != 1<<30 {
		t.Fatalf("applying no limit changed it to %d", got)
	}
}
