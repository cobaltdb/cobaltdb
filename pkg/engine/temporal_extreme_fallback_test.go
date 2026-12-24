package engine

import "testing"

// GREATEST/LEAST over a date read zero dates and zero parts as values,
// and compare the arguments' texts once one is no date, as MySQL does.
func TestTemporalExtremeZeroDatesAndTextFallback(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"SET sql_mode = ''",
		"CREATE TABLE tx (d DATE, t DATETIME, z DATE)",
		"INSERT INTO tx VALUES ('2024-01-01', '2024-01-01 10:00:00', '0000-00-00')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT LEAST(d, z) FROM tx", "0000-00-00"},
		{"SELECT GREATEST(d, z) FROM tx", "2024-01-01"},
		{"SELECT LEAST(d, '2024-00-05') FROM tx", "2024-00-05"},
		{"SELECT LEAST(t, '0000-00-00') FROM tx", "0000-00-00 00:00:00"},
		{"SELECT LEAST(d, 5, 20230101) FROM tx", "20230101"},
		{"SELECT LEAST(d, 1) FROM tx", "1"},
		{"SELECT LEAST(d, 'abc') FROM tx", "2024-01-01"},
		{"SELECT LEAST(d, 700101) FROM tx", "1970-01-01"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
