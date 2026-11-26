package integration

import "testing"

// MySQL 8.4 types aggregate arguments: a DOUBLE argument of BIT_AND/OR/XOR
// rounds half to even (BIT_OR(0.5e0) is 0, a DECIMAL 0.5 rounds to 1), an
// IF/CASE with a DOUBLE branch is a DOUBLE (SUM adds floats), and AVG of
// integers is a DECIMAL of scale 4, embedded in JSON with nine-digit
// fractions.
func TestAggregateArgumentDoubleTyping(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ad (id INT PRIMARY KEY, g INT, d DECIMAL(7,3), f DOUBLE, h VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO ad VALUES (1, 1, 0.5, 0.5, 'a'), (2, 2, 2.5, 2.5, 'bb'), (3, 2, 1.25, 0.001, NULL)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT BIT_OR(f), BIT_XOR(f), BIT_OR(d), BIT_XOR(d) FROM ad", "2|2|3|3"},
		{"SELECT BIT_OR(f) OVER (ORDER BY id) FROM ad ORDER BY id", "0;2;2"},
		{"SELECT SUM(IF(g > 1, d, f)), SUM(CASE WHEN g > 1 THEN d ELSE f END) FROM ad", "4.25|4.25"},
		{"SELECT CONCAT(AVG(LENGTH(h))), CONCAT(AVG(g)), CONCAT(LENGTH('abc') / 2) FROM ad", "1.5000|1.6667|1.5000"},
		{"SELECT JSON_ARRAY(AVG(g)), JSON_ARRAY(AVG(d)) FROM ad", "[1.666666666]|[1.416666666]"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
