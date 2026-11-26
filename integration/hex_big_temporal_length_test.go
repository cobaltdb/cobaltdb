package integration

import "testing"

// HEX of a number past BIGINT follows MySQL 8.4: BIGINT UNSIGNED values
// are exact and other numbers are clamped to BIGINT (they went through a
// float64 and came out as 8000000000000000).
func TestHexOfBigNumbers(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT HEX(18446744073709551615), HEX(18446744073709551614), "+
		"HEX(CAST(-1 AS UNSIGNED)), HEX(1e19), HEX(1e30), HEX(18446744073709551615.0), "+
		"HEX(-9223372036854775809), HEX(9223372036854775807.5), HEX(-1.5), HEX(2.5)"),
		"FFFFFFFFFFFFFFFF|FFFFFFFFFFFFFFFE|FFFFFFFFFFFFFFFF|7FFFFFFFFFFFFFFF|7FFFFFFFFFFFFFFF|"+
			"7FFFFFFFFFFFFFFF|8000000000000000|7FFFFFFFFFFFFFFF|FFFFFFFFFFFFFFFE|3"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A TIME, DATE or DATETIME value passed to an integer parameter is its
// number, as MySQL's val_int reads it (LEFT('abcdef', MAKETIME(0, 0, 3))
// is 'abc'; the text's leading integer gave 0, and a DATE its year).
func TestTemporalIntegerArguments(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT LEFT('abcdef', MAKETIME(0, 0, 3)), REPEAT('x', SEC_TO_TIME(4)), "+
		"LENGTH(SPACE(TIME('00:00:02'))), SUBSTR('abcdef', TIMEDIFF('00:00:05', '00:00:02')), "+
		"LEFT('abcdef', TIME('00:00:02.6')), LEFT('abc', '00:00:02'), RIGHT('abcdef', CAST('2024-01-01' AS DATE)) IS NULL"),
		"abc|xxxx|2|cdef|abc||false"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
