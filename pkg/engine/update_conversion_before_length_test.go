package engine

import (
	"strings"
	"testing"
)

// A strict UPDATE whose WHERE reads a row's text as a number with junk
// ('2024-01-01' + 0) fails with that 1292 before the row's too long new
// value (1406), as MySQL stops at the conversion; a too long value of an
// earlier row still comes first.
func TestUpdateConversionBeforeTooLongValue(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sc (id INT PRIMARY KEY, s VARCHAR(10))",
		"INSERT INTO sc VALUES (1, 'abcdefghij'), (2, '2024-01-01')")
	for _, c := range []struct{ q, want string }{
		{"UPDATE sc SET s = CONCAT(s, 'z') WHERE s + 0 >= 0", "Truncated incorrect DOUBLE value: 'abcdefghij'"},
		{"UPDATE sc SET s = CONCAT(s, 'z') WHERE id = 1 OR s + 0 > 0", "too long"},
	} {
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.q, err, c.want)
		}
	}
}
