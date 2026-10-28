package integration

import (
	"strings"
	"testing"
)

// TestWindowRangeFrames: an explicit RANGE frame was evaluated as ROWS, so
// RANGE ... CURRENT ROW left out the current row's peers and RANGE <n>
// PRECEDING/FOLLOWING counted n rows instead of the rows whose ORDER BY
// value is within n. A window function in ORDER BY was ignored.
func TestWindowRangeFrames(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE t (id INT PRIMARY KEY, g TEXT, v INT)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, 'a', 5), (2, 'b', 3), (3, 'a', 5), (4, 'c', 1), (5, 'b', 9), (6, 'a', 2), (7, 'a', 7), (8, 'b', 3)`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT id, COUNT(*) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id`,
			"1|6;2|4;3|6;4|1;5|8;6|2;7|7;8|4"},
		{`SELECT id, SUM(v) OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM t ORDER BY id`,
			"1|23;2|19;3|23;4|9;5|16;6|9;7|26;8|19"},
		{`SELECT id, SUM(v) OVER (ORDER BY v DESC RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY id`,
			"1|17;2|18;3|17;4|9;5|9;6|9;7|16;8|18"},
		{`SELECT id, COUNT(*) OVER (ORDER BY v RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) FROM t ORDER BY id`,
			"1|1;2|2;3|1;4|3;5|0;6|4;7|1;8|2"},
		{`SELECT id, COUNT(*) OVER (ORDER BY v RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t ORDER BY id`,
			"1|2;2|2;3|2;4|1;5|1;6|1;7|1;8|2"},
		{`SELECT id, FIRST_VALUE(v) OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t ORDER BY id`,
			"1|3;2|1;3|3;4|1;5|7;6|1;7|5;8|1"},
		{`SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY v DESC, id) LIMIT 3`, "5;7;1"},
		{`SELECT id FROM t ORDER BY -ROW_NUMBER() OVER (ORDER BY v, id) LIMIT 2`, "5;7"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// A value-offset RANGE frame needs exactly one ORDER BY expression.
	got := rowsToStr(t, db, ctx, `SELECT SUM(v) OVER (ORDER BY v, id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t`)
	if !strings.HasPrefix(got, "ERR:") {
		t.Errorf("RANGE offset frame with two ORDER BY items = %q, want an error", got)
	}
}
