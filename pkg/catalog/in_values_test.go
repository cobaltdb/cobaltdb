package catalog

import (
	"fmt"
	"hash/maphash"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestInValuesMixedTypes checks that inValues keeps the integers it met
// before a value of another type, and sorts and de-duplicates integers.
func TestInValuesMixedTypes(t *testing.T) {
	b := newInValues()
	for _, v := range []interface{}{int64(5), nil, int64(-2), int64(5), "7x", 2.5, int64(9)} {
		b.addRow([]interface{}{v}, true)
	}
	b.done()
	var got []string
	b.each(func(v interface{}) bool {
		got = append(got, fmt.Sprintf("%T:%v", v, v))
		return true
	})
	if fmt.Sprint(got) != "[int64:5 int64:-2 int64:5 string:7x float64:2.5 int64:9]" || b.n != 7 || !b.hasNull {
		t.Fatalf("mixed: %v n=%d null=%v", got, b.n, b.hasNull)
	}
	s := b.valueSet(foldNone)
	for v, want := range map[interface{}]bool{int64(-2): true, int64(7): true, 2.5: true, "9": true, int64(3): false} {
		if s.contains(v) != want {
			t.Errorf("contains(%v) = %v", v, !want)
		}
	}
	b = newInValues()
	for _, v := range []interface{}{int64(5), int64(-2), int64(5), int64(9)} {
		b.addRow([]interface{}{v}, false)
	}
	b.done()
	if fmt.Sprint(b.ints) != "[-2 5 9]" || b.hasNull {
		t.Fatalf("ints: %v", b.ints)
	}
	s = b.valueSet(foldNone)
	for v, want := range map[interface{}]bool{int64(9): true, int64(4): false, "5": true, 9.0: true} {
		if s.contains(v) != want {
			t.Errorf("ints: contains(%v) = %v", v, !want)
		}
	}
}

// TestInValueKeysFindEveryEqualValue checks that a value looked up by its
// inLookupKeys meets every value predicateCompare or compareValues finds
// equal to it, kept under its inValueKeys, and that strings looked up
// meet no text that only shares their leading number.
func TestInValueKeysFindEveryEqualValue(t *testing.T) {
	abc := "abc"
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	vals := []interface{}{
		int64(0), int64(1), int64(-1), int64(5), int64(100), int64(2024), int64(1<<53 + 1), int64(1000),
		uint64(1<<63 + 5), 0.0, 5.0, 2.5, -0.5, 1e3, true, false, query.Decimal("5.00"), query.Decimal("2024"),
		"5", "5.0", "05", " 5", "5x", "abc", "ABC", "", "-0", "0.0", "1e3", "1000", "0x10", "2024",
		"2024-01-01", "2024-01-01 00:00:00", "2024-01-01 00:00:00.000", "2024-01-01 10:00:00", "2024-01-02",
		"100:00:00", "0100:00:00", "100:00:00.0", "-00:00:01", "-0:00:01", "00:00:00", "-00:00:00",
		"000:00:00", "00:00:01", "10:30:00", "010:30:00", StringBox{&abc}, []byte("abc"), []byte("5"), []byte("5x"), []byte(" 5.0"), []byte("1e3"),
		day, valueToString(day), []byte(valueToString(day)),
	}
	for _, a := range vals {
		look := map[string]bool{}
		for _, k := range inLookupKeys(a) {
			look[k] = true
		}
		for _, b := range vals {
			if predicateCompare(a, b) != 0 && compareValues(a, b) != 0 {
				continue
			}
			found := false
			for _, k := range inValueKeys(b) {
				found = found || look[k]
			}
			if !found {
				t.Errorf("%T %v does not find the equal %T %v: %v vs %v", a, a, b, b, inLookupKeys(a), inValueKeys(b))
			}
		}
	}
	b := newInValues()
	for i := 0; i < 5000; i++ {
		b.addRow([]interface{}{fmt.Sprintf("x%d", i)}, false)
	}
	b.done()
	s := b.valueSet(foldNone)
	for _, v := range []interface{}{"zzz", "x5000", "0x1"} {
		n := s.candidates(v)
		if n != 0 || s.contains(v) {
			t.Errorf("%v: %d candidates", v, n)
		}
	}
	if !s.contains("x42") || !s.contains(int64(0)) || s.contains(int64(1)) {
		t.Error("x42 or 0 not found, or 1 found")
	}
}

// TestInValueSetConfirmsEveryValueOfAKey checks that a lookup compares
// every value filed under its key's hash, not only the first: the dates
// and date-times of one day share a key, and the date found equal to the
// midnight date-time is filed second.
func TestInValueSetConfirmsEveryValueOfAKey(t *testing.T) {
	b := newInValues()
	for _, v := range []interface{}{"2024-01-01 10:00:00", "2024-01-01", "2024-01-01 11:00:00", "2024-01-01 12:00:00", "2024-01-01 13:00:00"} {
		b.addRow([]interface{}{v}, false)
	}
	b.done()
	s := b.valueSet(foldNone)
	if !s.contains("2024-01-01 00:00:00") || s.contains("2024-01-01 09:00:00") || !s.contains("2024-01-01 13:00:00") {
		t.Fatal("the midnight date-time is not found, or another time of the day is")
	}
	if n := s.candidates("2024-01-01 09:00:00"); n != 5 {
		t.Fatalf("a time of the day meets %d values, want the 5 of its date key", n)
	}
}

// candidates counts the values a lookup of v compares with (tests).
func (s *inValueSet) candidates(v interface{}) int {
	n := 0
	for _, k := range inLookupKeys(v) {
		h := maphash.String(inKeySeed, k)
		for _, e := range s.idx {
			if e.h == h {
				n++
			}
		}
	}
	return n
}
