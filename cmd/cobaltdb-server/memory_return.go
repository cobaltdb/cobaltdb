package main

import (
	"runtime/debug"
	"runtime/metrics"
	"time"
)

// Returning memory after large statements. A statement that built a large
// result or many groups leaves its garbage in the heap until the next
// collection, and an idle server allocates nothing to start one: after a
// 1M-group GROUP BY the server kept 937 MB of RSS until the runtime's
// two-minute forced collection brought it back to 301 MB, holding the
// machine's memory meanwhile. memoryReturner checks the heap every
// interval: when no collection ran since the last check (a busy server
// collects often, and is left alone) and the heap grew well past its size
// after the last return, it collects and returns the free memory to the
// operating system (debug.FreeOSMemory). -memory-return=false turns it off.

const memoryReturnInterval = 10 * time.Second

type memoryReturner struct {
	lastCycles uint64
	floor      uint64 // the heap after the last return
	read       func() (cycles, heap uint64)
	free       func()
}

func newMemoryReturner() *memoryReturner {
	samples := []metrics.Sample{
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
	}
	read := func() (uint64, uint64) {
		metrics.Read(samples)
		var heap uint64
		for _, s := range samples[1:] {
			if s.Value.Kind() == metrics.KindUint64 {
				heap += s.Value.Uint64()
			}
		}
		var cycles uint64
		if samples[0].Value.Kind() == metrics.KindUint64 {
			cycles = samples[0].Value.Uint64()
		}
		return cycles, heap
	}
	m := &memoryReturner{read: read, free: debug.FreeOSMemory}
	m.lastCycles, _ = read()
	return m
}

// tick checks the heap once; it reports whether it returned memory.
func (m *memoryReturner) tick() bool {
	cycles, heap := m.read()
	idle := cycles == m.lastCycles
	m.lastCycles = cycles
	// Past half again its size after the last return, and 64 MiB: a large
	// live heap growing slowly is collected about as often as the
	// runtime would.
	if !idle || heap < m.floor+m.floor/2+64<<20 {
		return false
	}
	m.free()
	m.lastCycles, m.floor = m.read()
	return true
}

// run ticks every interval until stop is closed.
func (m *memoryReturner) run(interval time.Duration, stop <-chan struct{}) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			m.tick()
		}
	}
}
