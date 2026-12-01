package main

import (
	"fmt"
	"math"
	"runtime/debug"
	"strconv"
	"strings"
)

// The server's Go heap grows to about twice its live data between garbage
// collections (GOGC=100), so a large sort or GROUP BY with 330 MB live
// peaked near 850 MB of RSS. -memory-limit ([server] memory_limit) sets
// the runtime's soft memory limit (debug.SetMemoryLimit, as GOMEMLIMIT
// does): the collector runs more often as the heap nears it, and above it
// spends at most about half the CPU, so the limit trades CPU for memory and
// never fails a query. Without it the GOMEMLIMIT environment variable, if
// any, applies, else a share of the cgroup's memory limit
// (cgroup_memory_limit.go).

// parseMemoryLimit reads a size in bytes: a number, optionally followed by
// K, M, G or T (KiB, MiB, GiB, TiB also; powers of 1024, as MySQL sizes
// are). 0 means no limit.
func parseMemoryLimit(s string) (int64, error) {
	t := strings.TrimSpace(s)
	mult := int64(1)
	upper := strings.ToUpper(t)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"KIB", 1 << 10}, {"MIB", 1 << 20}, {"GIB", 1 << 30}, {"TIB", 1 << 40}, {"K", 1 << 10}, {"M", 1 << 20}, {"G", 1 << 30}, {"T", 1 << 40}, {"B", 1}} {
		if strings.HasSuffix(upper, u.suffix) {
			t = strings.TrimSpace(t[:len(t)-len(u.suffix)])
			mult = u.mult
			break
		}
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%q is not a size (a number of bytes, or with K, M, G or T)", s)
	}
	if n > math.MaxInt64/mult {
		return 0, fmt.Errorf("%q is too large", s)
	}
	n *= mult
	if n != 0 && n < 64<<20 {
		return 0, fmt.Errorf("%q is below 64 MiB", s)
	}
	return n, nil
}

// applyMemoryLimit sets the soft memory limit; 0 leaves the runtime's.
func applyMemoryLimit(n int64) {
	if n > 0 {
		debug.SetMemoryLimit(n)
	}
}
