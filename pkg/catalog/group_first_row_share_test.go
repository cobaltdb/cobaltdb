package catalog

import (
	"strings"
	"testing"
	"unsafe"
)

// A streamed group's first row takes a text value's bytes from the
// group's key when the key holds them (detachRowWithin), so a GROUP BY of
// a text column keeps each value once; values the key does not hold (a
// folded key's original spelling, other columns) are copied, never left
// viewing the scan's bytes, and unkept columns are NULL.
func TestGroupFirstRowSharesKeyBytes(t *testing.T) {
	scan := []byte("Alpha|beta|gamma")
	view := func(i, j int) string { return unsafe.String(&scan[i], j-i) }
	alpha, beta, gamma := view(0, 5), view(6, 10), view(11, 16)
	box := StringBox{ptr: &gamma}
	key := strings.Join([]string{"S:alpha", "S:beta", "S:gamma"}, "\x00") // alpha folded
	row := []interface{}{alpha, beta, box, int64(7), beta}
	out := detachRowWithin(row, []bool{true, true, true, true, false}, key)

	inKey := func(s string) bool {
		p, k := uintptr(unsafe.Pointer(unsafe.StringData(s))), uintptr(unsafe.Pointer(unsafe.StringData(key)))
		return p >= k && p < k+uintptr(len(key))
	}
	inScan := func(s string) bool {
		p, b := uintptr(unsafe.Pointer(unsafe.StringData(s))), uintptr(unsafe.Pointer(&scan[0]))
		return p >= b && p < b+uintptr(len(scan))
	}
	if got := out[1].(string); got != "beta" || !inKey(got) {
		t.Errorf("beta: %q, shares the key %v", got, inKey(got))
	}
	if got := out[2].(StringBox); got.String() != "gamma" || !inKey(*got.ptr) {
		t.Errorf("boxed gamma: %q, shares the key %v", got.String(), inKey(*got.ptr))
	}
	if got := out[0].(string); got != "Alpha" || inKey(got) || inScan(got) {
		t.Errorf("Alpha: %q, shares the key %v, views the scan %v", got, inKey(got), inScan(got))
	}
	if out[3] != int64(7) || out[4] != nil {
		t.Errorf("other columns: %v %v", out[3], out[4])
	}
	for i := range scan {
		scan[i] = 'x' // the scan's buffer is reused
	}
	if out[0] != "Alpha" || out[1] != "beta" || out[2].(StringBox).String() != "gamma" {
		t.Errorf("first row changed with the scan's bytes: %v", out)
	}
}
