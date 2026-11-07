package integration

import "testing"

// BIT_AND, BIT_OR and BIT_XOR were unknown functions, and STDDEV/VARIANCE
// (and the bit aggregates) read NULL as window functions. Expected values
// are MySQL 8.4's.
func TestBitAggregatesAndStatisticalWindows(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, n INT, g VARCHAR(5))",
		"INSERT INTO s VALUES (1, 12, 'a'), (2, 10, 'a'), (3, 7, 'b'), (4, NULL, 'b')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT BIT_AND(n), BIT_OR(n), BIT_XOR(n) FROM s", "0|15|1"},
		{"SELECT g, BIT_AND(n), BIT_OR(n), BIT_XOR(n) FROM s GROUP BY g ORDER BY g", "a|8|14|6;b|7|7|7"},
		{"SELECT BIT_AND(n), BIT_OR(n), BIT_XOR(n) FROM s WHERE id > 10", "18446744073709551615|0|0"},
		{"SELECT s.g, BIT_OR(t.n) FROM s JOIN s t ON t.g = s.g GROUP BY s.g ORDER BY s.g", "a|14;b|7"},
		{"SELECT BIT_AND(-1), BIT_OR(-2)", "18446744073709551615|18446744073709551614"},
		{"SELECT id, BIT_OR(n) OVER (PARTITION BY g) FROM s ORDER BY id", "1|14;2|14;3|7;4|7"},
		{"SELECT id, STDDEV_POP(n) OVER (PARTITION BY g) FROM s ORDER BY id", "1|1;2|1;3|0;4|0"},
		{"SELECT id, BIT_XOR(n) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM s ORDER BY id", "1|12;2|6;3|13;4|7"},
		{"SELECT id, VAR_SAMP(n) OVER (ORDER BY id) IS NULL FROM s ORDER BY id", "1|true;2|false;3|false;4|false"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
}
