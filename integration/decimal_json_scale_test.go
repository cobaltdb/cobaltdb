package integration

import "testing"

// JSON_ARRAY/JSON_OBJECT/JSON_ARRAYAGG embed a DECIMAL value past 15
// digits (a query.Decimal) with its scale, as they do smaller ones and as
// MySQL does: a DECIMAL(17,4) 1234691346912.4690 lost its trailing 0, and
// an exact AVG is written in MySQL's nine-digit words.
func TestBigDecimalJSONScale(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE dj (id INT PRIMARY KEY, b DECIMAL(17,4), c DECIMAL(8,4))",
		"INSERT INTO dj VALUES (1, 1234691346912.4690, 1.5000), (2, 12.5000, 2.0000)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT JSON_ARRAY(b, c), JSON_OBJECT('b', b) FROM dj WHERE id = 1", `[1234691346912.4690, 1.5000]|{"b": 1234691346912.4690}`},
		{"SELECT JSON_ARRAY(AVG(b)), JSON_ARRAY(SUM(b)), JSON_ARRAYAGG(b) FROM dj",
			"[617345673462.484500000]|[1234691346924.9690]|[1234691346912.4690, 12.5000]"},
		{"SELECT JSON_ARRAY(b * 2, b / 2) FROM dj WHERE id = 1", "[2469382693824.9380, 617345673456.234500000]"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
