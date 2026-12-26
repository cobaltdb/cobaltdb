package integration

import "testing"

// TestLargeRealInRowWithEscapedString: a row whose text needs JSON escaping
// is encoded by encoding/json, which writes a REAL of 1e20 as the digits
// 100000000000000000000. The row decoder parsed digit runs as int64 without
// an overflow check, so the value came back wrapped (1e20 read as
// 7766279631452241920, 1e19 as -8446744073709551616) with no error.
func TestLargeRealInRowWithEscapedString(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE t (id INT PRIMARY KEY, r REAL, i BIGINT, s TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, 1e20, 9223372036854775807, 'q"uote'), (2, 1e19, -9223372036854775808, 'back\\slash'), (3, -1e20, 0, 'plain')`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT r > 9e19 AND r < 2e20 FROM t WHERE id = 1`, "true"},
		{`SELECT r > 9e18 AND r < 2e19 FROM t WHERE id = 2`, "true"},
		{`SELECT i FROM t WHERE id = 1`, "9223372036854775807"},
		{`SELECT i FROM t WHERE id = 2`, "-9223372036854775808"},
		{`SELECT COUNT(*) FROM t WHERE r > 0`, "2"},
		{`SELECT SUM(r) > 1.05e20 AND SUM(r) < 1.15e20 FROM t WHERE id < 3`, "true"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
