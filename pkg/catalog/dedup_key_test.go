package catalog

import (
	"strings"
	"testing"
)

// rowKeyForDedup keys text by its bytes, not their hex (which doubled the
// keys DISTINCT and set operations hold per value), and keeps text and
// numbers apart while equal values of either kind still share a key.
func TestDedupKeyCompactAndTagged(t *testing.T) {
	long := strings.Repeat("x", 120)
	if n := len(rowKeyForDedup([]interface{}{long})); n > 125 {
		t.Fatalf("key of a 120-byte value is %d bytes", n)
	}
	abc := "abc"
	same := [][2][]interface{}{
		{{"abc"}, {[]byte("abc")}},
		{{"abc"}, {StringBox{ptr: &abc}}},
		{{int64(5)}, {5}},
		{{int64(5)}, {float64(5)}},
		{{int64(1)}, {true}},
		{{nil, "a"}, {nil, "a"}},
	}
	for _, p := range same {
		if rowKeyForDedup(p[0]) != rowKeyForDedup(p[1]) {
			t.Errorf("%#v and %#v have different keys", p[0], p[1])
		}
	}
	differ := [][2][]interface{}{
		{{"5"}, {int64(35)}}, // the hex text of '5' was the key of 35
		{{"5"}, {int64(5)}},
		{{nil}, {""}},
		{{"a", "b"}, {"ab", ""}},
		{{"a\x00"}, {"a", nil}},
		{{float64(1.5)}, {int64(15)}},
	}
	for _, p := range differ {
		if rowKeyForDedup(p[0]) == rowKeyForDedup(p[1]) {
			t.Errorf("%#v and %#v share a key", p[0], p[1])
		}
	}
}
