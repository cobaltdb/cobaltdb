package catalog

import "testing"

// TestCanonicalTemporalWriteMatchesFullParse checks the canonical fast
// path of normalizeTemporalValue against the full parse: every value it
// accepts must come out of the full parse unchanged.
func TestCanonicalTemporalWriteMatchesFullParse(t *testing.T) {
	values := []string{
		"2024-01-31", "2024-02-29", "2023-02-29", "2024-04-31", "0000-00-00", "2024-00-10",
		"2024-01-31 23:59:59", "2024-01-31 24:00:00", "2024-01-31 23:60:00", "1970-01-01 00:00:00",
		"1970-01-01 00:00:01", "2038-01-19 03:14:07", "2038-01-19 03:14:08", "2024-01-31 10:11:12.123",
		"2024-01-31 10:11:12.123456", "2024-1-31", "2024-01-31T10:11:12", "9999-12-31 23:59:59",
	}
	accepted := 0
	for _, k := range []temporalKind{temporalDate, temporalDatetime, temporalTimestamp} {
		for _, fsp := range []int{0, 3, 6} {
			for _, v := range values {
				if !canonicalTemporalWrite(v, k, fsp) {
					continue
				}
				accepted++
				// The full parse, bypassing the fast path.
				full, err := normalizeTemporalValue(v+" ", k, fsp)
				if err != nil || full != v {
					t.Errorf("kind %d fsp %d %q: fast path accepts it, full parse gives %v, %v", k, fsp, v, full, err)
				}
			}
		}
	}
	if accepted < 10 {
		t.Fatalf("fast path accepted only %d values", accepted)
	}
}
