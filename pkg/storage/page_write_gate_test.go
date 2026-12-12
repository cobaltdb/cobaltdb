package storage

import (
	"testing"
	"time"
)

func TestBufferPoolPageWriteGateIsolatedAcrossPools(t *testing.T) {
	bp1, err := NewBufferPoolWithError(8, NewMemory())
	if err != nil {
		t.Fatalf("NewBufferPoolWithError(bp1): %v", err)
	}
	defer bp1.Close()

	bp2, err := NewBufferPoolWithError(8, NewMemory())
	if err != nil {
		t.Fatalf("NewBufferPoolWithError(bp2): %v", err)
	}
	defer bp2.Close()

	// Pausing page writes on bp1 (e.g. during checkpoint) must NOT block
	// concurrent HoldPageWrites on bp2.
	unpause1 := bp1.PausePageWrites()
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			unpause1()
		}
	}
	defer releaseOnce()

	done := make(chan struct{})
	go func() {
		release := bp2.HoldPageWrites()
		release()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("PausePageWrites on bp1 blocked HoldPageWrites on independent bp2")
	}

	// Verify HoldPageWrites on bp1 itself IS blocked until unpause1 runs.
	bp1Entered := make(chan struct{})
	go func() {
		release := bp1.HoldPageWrites()
		close(bp1Entered)
		release()
	}()

	select {
	case <-bp1Entered:
		t.Fatal("HoldPageWrites on bp1 should block while bp1.PausePageWrites is held")
	case <-time.After(30 * time.Millisecond):
	}

	releaseOnce()
	select {
	case <-bp1Entered:
	case <-time.After(time.Second):
		t.Fatal("HoldPageWrites on bp1 did not unblock after PausePageWrites released")
	}
}
