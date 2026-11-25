package integration

import "testing"

// REGEXP_REPLACE reads number arguments as their text, as MySQL 8.4
// does: REGEXP_REPLACE(123, 'a', 'x') was ” and a number pattern was
// "Illegal argument to a regular expression".
func TestRegexpReplaceOfNumbers(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE rr (id INT PRIMARY KEY, n INT, d DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO rr VALUES (1, 1203, 2.5)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT REGEXP_REPLACE(123, 'a', 'x'), REGEXP_REPLACE('a1', 1, 2), REGEXP_REPLACE('aXa', 'X', 5), REGEXP_REPLACE(2.5e0, '5', 'x')", "123|a2|a5a|2.x"},
		{"SELECT REGEXP_REPLACE(n, '0', ''), REGEXP_REPLACE(d, '[.]', ',') FROM rr", "123|2,5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
