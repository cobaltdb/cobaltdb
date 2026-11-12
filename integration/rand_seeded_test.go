package integration

import (
	"context"
	"testing"
)

// TestSeededRandMatchesMySQL pins MySQL 8.4's results: RAND(N) is MySQL's
// deterministic generator, one sequence per statement for a constant N
// (so ORDER BY RAND(42) LIMIT/OFFSET pages are stable across runs) and
// seeded again per row for RAND(col). RAND(N) ignored its seed.
func TestSeededRandMatchesMySQL(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (id INT PRIMARY KEY, a INT)")
	mustExec(t, db, ctx, "INSERT INTO r VALUES (1, 1), (2, 1), (3, 2), (4, 3), (5, 5), (6, 8), (7, 13), (8, 21)")
	cases := []struct{ q, want string }{
		{"SELECT ROUND(RAND(100)*10) FROM r", "2;7;10;7;5;4;7;4"},
		{"SELECT id FROM r ORDER BY RAND(42)", "6;2;8;4;7;5;1;3"},
		{"SELECT id FROM r ORDER BY RAND(42) LIMIT 3 OFFSET 2", "8;4;7"},
		{"SELECT ROUND(RAND(a) * 1000) FROM r ORDER BY id", "405;405;656;906;406;157;408;409"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
