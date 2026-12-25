package protocol

import "testing"

// A BIT column's values go out as big-endian bytes of its width, BIT(64)
// values past BIGINT (uint64) too: they were written as decimal text.
func TestBitBytesWritesUnsignedValues(t *testing.T) {
	for _, tc := range []struct {
		v     interface{}
		width int
		want  string
	}{
		{int64(5), 1, "\x05"},
		{uint64(18446744073709551615), 8, "\xff\xff\xff\xff\xff\xff\xff\xff"},
		{int64(10), 8, "\x00\x00\x00\x00\x00\x00\x00\x0a"},
		{true, 1, "\x01"},
	} {
		got, ok := bitBytes(tc.v, tc.width)
		if !ok || got != tc.want {
			t.Errorf("bitBytes(%v, %d) = %q, %v; want %q", tc.v, tc.width, got, ok, tc.want)
		}
	}
}
