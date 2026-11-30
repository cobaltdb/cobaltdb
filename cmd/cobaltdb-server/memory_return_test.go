package main

import "testing"

// The returner collects only when no collection ran since its last check
// and the heap grew past half again its size after the last return plus
// 64 MiB.
func TestMemoryReturnerReturnsIdleGrowth(t *testing.T) {
	var cycles, heap uint64
	frees := 0
	m := &memoryReturner{
		read: func() (uint64, uint64) { return cycles, heap },
		free: func() { frees++; cycles++; heap = 100 << 20 },
	}
	const mib = 1 << 20
	heap = 900 * mib
	cycles = 3 // a collection ran since the returner started
	if m.tick() {
		t.Fatal("returned while collections run")
	}
	if !m.tick() || frees != 1 || m.floor != 100*mib {
		t.Fatalf("an idle large heap was not returned (frees %d, floor %d)", frees, m.floor)
	}
	heap = 190 * mib // under 100 + 50 + 64
	if m.tick() {
		t.Fatal("returned a heap that barely grew")
	}
	heap = 300 * mib
	if !m.tick() || frees != 2 {
		t.Fatal("an idle heap past the margin was not returned")
	}
	heap = 900 * mib
	cycles += 5 // busy: the runtime collects
	if m.tick() {
		t.Fatal("returned while busy")
	}
	if _, h := newMemoryReturner().read(); h == 0 {
		t.Fatal("the runtime metrics read no heap")
	}
}

// [server] memory_return is read by the strict config loader.
func TestMemoryReturnConfigKey(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[server]\nmemory_return = false\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cv.MemoryReturn == nil || *cv.MemoryReturn {
		t.Fatalf("memory_return = %v", cv.MemoryReturn)
	}
	if _, err := loadConfigFile(writeConfig(t, "[server]\nmemory_return = maybe\n")); err == nil {
		t.Fatal("memory_return = maybe was accepted")
	}
}
