package integration

import "testing"

// TestCurrentTimestampKeywords: CURRENT_DATE, CURRENT_TIME,
// CURRENT_TIMESTAMP and LOCALTIMESTAMP without parentheses resolved as
// column names ("column not found"), and a column DEFAULT CURRENT_TIMESTAMP
// stored the literal text 'CURRENT_TIMESTAMP' instead of the time.
func TestCurrentTimestampKeywords(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, c TIMESTAMP DEFAULT CURRENT_TIMESTAMP, e DATE DEFAULT CURRENT_DATE, `current_date` TEXT)")
	mustExec(t, db, ctx, "INSERT INTO d (id, `current_date`) VALUES (1, 'x')")

	for _, tc := range []struct{ sql, want string }{
		{`SELECT CURRENT_DATE = CURRENT_DATE(), CURRENT_TIMESTAMP IS NOT NULL, CURRENT_TIME IS NOT NULL, LOCALTIMESTAMP IS NOT NULL`, "true|true|true|true"},
		{`SELECT c LIKE '____-__-__ __:__:__', e LIKE '____-__-__', e = CURRENT_DATE FROM d`, "true|true|true"},
		// A quoted identifier is still a column.
		{"SELECT `current_date` FROM d", "x"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
