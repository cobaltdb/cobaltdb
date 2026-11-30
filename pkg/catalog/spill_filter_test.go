package catalog

import (
	"strconv"
	"testing"
)

// The spill filter never misses a key it holds, across parts, and answers
// most absent keys without a lookup.
func TestSpillFilterHoldsEveryKey(t *testing.T) {
	f := newSpillFilter()
	if f.mayHold([]byte("t\x00k")) {
		t.Fatal("an empty filter holds a key")
	}
	n := 0
	for part := 0; part < 5; part++ {
		var keys [][]byte
		for i := 0; i < 1000*(part+1); i++ {
			keys = append(keys, []byte("t\x00"+strconv.Itoa(n)))
			n++
		}
		f.addPart(keys)
	}
	for i := 0; i < n; i++ {
		if !f.mayHold([]byte("t\x00" + strconv.Itoa(i))) {
			t.Fatalf("key %d missed", i)
		}
	}
	fp := 0
	for i := n; i < n+100000; i++ {
		if f.mayHold([]byte("t\x00" + strconv.Itoa(i))) {
			fp++
		}
	}
	// Five parts at ~1.2% each.
	if fp > 8000 {
		t.Fatalf("%d false positives in 100000", fp)
	}
	var nilFilter *spillFilter
	if !nilFilter.mayHold([]byte("x")) {
		t.Fatal("a nil filter must hold every key")
	}
}
