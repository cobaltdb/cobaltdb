package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// A server in a container (docker --memory, a Kubernetes limit, a systemd
// MemoryMax) is killed when its cgroup passes its memory limit, and the Go
// runtime does not read that limit: with GOGC=100 the heap grows to about
// twice its live data, so a statement holding 600 MB in a 1 GiB container
// was killed although its data fit. Without -memory-limit, [server]
// memory_limit or GOMEMLIMIT, the server sets the soft memory limit to
// cgroupLimitShare of the smallest memory limit of its cgroup and the
// cgroups above it (cgroup v2 memory.max, v1 memory.limit_in_bytes), so
// the collector works harder as memory nears it instead.

// cgroupLimitShare is the part of the cgroup's limit given to the heap
// (the rest: goroutine stacks, runtime metadata, the binary).
const cgroupLimitShare = 0.9

// cgroupMemoryLimit returns the smallest memory limit of the process's
// cgroups, 0 when none is set. root is the cgroup file system's mount
// ("/sys/fs/cgroup") and procCgroup the content of /proc/self/cgroup.
func cgroupMemoryLimit(root, procCgroup string) int64 {
	var limit int64
	note := func(path string) {
		data, err := os.ReadFile(path) // #nosec G304 G703 -- cgroup file system paths
		if err != nil {
			return
		}
		v := strings.TrimSpace(string(data))
		n, err := strconv.ParseInt(v, 10, 64)
		// "max" (v2) or a page-rounded maximum (v1) mean no limit.
		if err != nil || n <= 0 || n >= 1<<62 {
			return
		}
		if limit == 0 || n < limit {
			limit = n
		}
	}
	for _, line := range strings.Split(procCgroup, "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		var dir, file string
		switch {
		case parts[0] == "0" && parts[1] == "": // cgroup v2
			dir, file = root, "memory.max"
		case hasController(parts[1], "memory"): // cgroup v1
			dir, file = filepath.Join(root, "memory"), "memory.limit_in_bytes"
		default:
			continue
		}
		// The cgroup and every one above it, up to the mount.
		p := filepath.Clean("/" + parts[2])
		for {
			note(filepath.Join(dir, p, file))
			if p == "/" {
				break
			}
			p = filepath.Dir(p)
		}
	}
	return limit
}

func hasController(list, name string) bool {
	for _, c := range strings.Split(list, ",") {
		if c == name {
			return true
		}
	}
	return false
}

// cgroupDefaultMemoryLimit is the soft memory limit the server takes when
// none is configured: cgroupLimitShare of the cgroup's limit, 0 for none.
func cgroupDefaultMemoryLimit() (heap, cgroup int64) {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0, 0
	}
	cgroup = cgroupMemoryLimit("/sys/fs/cgroup", string(data))
	if cgroup == 0 {
		return 0, 0
	}
	return int64(float64(cgroup) * cgroupLimitShare), cgroup
}
