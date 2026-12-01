package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The default soft memory limit comes from the smallest memory limit of
// the server's cgroup and those above it, in cgroup v2 and v1 layouts.
func TestCgroupMemoryLimit(t *testing.T) {
	write := func(root, rel, v string) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(v+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// v2: the limit is set on a parent (a pod), the container's own is max.
	v2 := t.TempDir()
	write(v2, "memory.max", "max")
	write(v2, "kubepods/pod1/memory.max", "1073741824")
	write(v2, "kubepods/pod1/c1/memory.max", "max")
	if got := cgroupMemoryLimit(v2, "0::/kubepods/pod1/c1\n"); got != 1<<30 {
		t.Fatalf("v2 parent limit: %d", got)
	}
	write(v2, "kubepods/pod1/c1/memory.max", "536870912")
	if got := cgroupMemoryLimit(v2, "0::/kubepods/pod1/c1\n"); got != 512<<20 {
		t.Fatalf("v2 own limit: %d", got)
	}
	if got := cgroupMemoryLimit(v2, "0::/\n"); got != 0 {
		t.Fatalf("v2 without a limit: %d", got)
	}
	// v1: unlimited is a page-rounded maximum.
	v1 := t.TempDir()
	write(v1, "memory/memory.limit_in_bytes", "9223372036854771712")
	write(v1, "memory/docker/x/memory.limit_in_bytes", "268435456")
	if got := cgroupMemoryLimit(v1, "5:cpu,cpuacct:/docker/x\n4:memory:/docker/x\n"); got != 256<<20 {
		t.Fatalf("v1 limit: %d", got)
	}
	if got := cgroupMemoryLimit(v1, "4:memory:/\n"); got != 0 {
		t.Fatalf("v1 without a limit: %d", got)
	}
	if got := cgroupMemoryLimit(t.TempDir(), "garbage\n0::/none\n"); got != 0 {
		t.Fatalf("missing files: %d", got)
	}
}

// memory_limit = 0 is a setting (no limit, no cgroup default), unlike an
// absent or empty key.
func TestConfigMemoryLimitZeroIsSet(t *testing.T) {
	for _, tc := range []struct {
		line string
		set  bool
	}{{"memory_limit = 0", true}, {"memory_limit =", false}, {"", false}} {
		cv, err := loadConfigFile(writeConfig(t, "[server]\n"+tc.line+"\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cv.MemoryLimitSet != tc.set || cv.MemoryLimit != 0 {
			t.Fatalf("%q: set %v, limit %d", tc.line, cv.MemoryLimitSet, cv.MemoryLimit)
		}
	}
}
