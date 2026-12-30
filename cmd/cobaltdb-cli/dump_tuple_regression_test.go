package main

import "testing"

func TestDumpTupleRegression(t *testing.T) {
	cols := []int{0, 1}
	a, ok := dumpTupleKey([]any{"a\x00string:b", "c"}, cols)
	b, otherOK := dumpTupleKey([]any{"a", "b\x00string:c"}, cols)
	if !ok || !otherOK || a == b {
		t.Fatal("different composite keys must be distinct")
	}
}
