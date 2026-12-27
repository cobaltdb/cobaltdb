package engine

import "testing"

// String results go up to max_allowed_packet (64 MiB) as in MySQL 8.4
// (they were cut at 10 MiB: NULL or an error), and past it a function
// returns NULL with warning 1301; LPAD/RPAD count the padded characters
// at four bytes.
func TestStringResultsUpToMaxAllowedPacket(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT LENGTH(REPEAT('a', 20000000)), LENGTH(CONCAT(REPEAT('a', 6000000), REPEAT('b', 6000000))), LENGTH(REPLACE(REPEAT('a', 1000000), 'a', REPEAT('b', 20))), LENGTH(RPAD('a', 16777216, 'b')), LENGTH(LPAD('abc', 2, 'x'))"
	if got, want := queryRowsText(t, db, ctx, q), "20000000,12000000,20000000,16777216,2"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	q = "SELECT LENGTH(REPEAT('a', 70000000)), LENGTH(LPAD('a', 20000000, 'b')), LENGTH(REPLACE(REPEAT('a', 1000000), 'a', REPEAT('b', 100)))"
	if got, want := queryRowsText(t, db, ctx, q), "<nil>,<nil>,<nil>"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want := "Warning,0,Result of repeat() was larger than max_allowed_packet (67108864) - truncated" +
		" Warning,0,Result of lpad() was larger than max_allowed_packet (67108864) - truncated" +
		" Warning,0,Result of replace() was larger than max_allowed_packet (67108864) - truncated"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	// Functions checked on their result, and EXPORT_SET on MySQL's
	// estimate (ten bits of the longer string).
	q = "SELECT LENGTH(JSON_ARRAY(REPEAT('a', 34000000), REPEAT('b', 34000000))), LENGTH(EXPORT_SET(5, REPEAT('y', 10000000), 'n', ',', 10)), LENGTH(EXPORT_SET(5, REPEAT('y', 1000000), 'n', ',', 10))"
	if got, want := queryRowsText(t, db, ctx, q), "<nil>,<nil>,2000017"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want = "Warning,0,Result of json_array() was larger than max_allowed_packet (67108864) - truncated" +
		" Warning,0,Result of export_set() was larger than max_allowed_packet (67108864) - truncated"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
}
