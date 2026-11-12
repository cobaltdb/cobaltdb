package integration

import (
	"context"
	"testing"
)

// TestRoundTruncateExtremeDigits pins MySQL 8.4's results: ROUND and
// TRUNCATE with a digit count past any double's precision return x (they
// were NULL), with a count below -308 they return 0, and with a NULL count
// NULL (TRUNCATE(.1, NULL) was 0).
func TestRoundTruncateExtremeDigits(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ q, want string }{
		{"SELECT round(1e0, -309), truncate(1e0, -309), truncate(1e1, 308), truncate(1.5, 2147483640), round(1.5, 4294967296)", "0|0|10|1.5|1.5"},
		{"SELECT round(1.5, -2147483649), truncate(4, -4294967200), TRUNCATE(0.1, NULL), ROUND(1.5, NULL)", "0|0|NULL|NULL"},
		{"SELECT round(123.456, 2), truncate(123.456, 1), round(1234, -2)", "123.46|123.4|1200"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}

// TestSeededRandPerCallSite pins MySQL 8.4: each RAND(N) item of a
// statement has its own sequence, so RAND(5) = RAND(5) is true and
// RAND(2) next to RAND(?) bound to 2 gives one value twice.
func TestSeededRandPerCallSite(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r1 (a INT PRIMARY KEY)")
	mustExec(t, db, ctx, "INSERT INTO r1 VALUES (1), (2), (3)")
	if got := rowsToStr(t, db, ctx, "SELECT RAND(5) = RAND(5) FROM r1"); got != "true;true;true" {
		t.Fatalf("RAND(5) = RAND(5): %s", got)
	}
	rows, err := db.Query(ctx, "SELECT CAST(RAND(2) * 1000 AS UNSIGNED), CAST(RAND(?) * 1000 AS UNSIGNED) FROM r1 WHERE a = 1", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var x, y int64
	if !rows.Next() || rows.Scan(&x, &y) != nil || x != 656 || y != 656 {
		t.Fatalf("RAND(2), RAND(?): %d, %d, want 656, 656", x, y)
	}
}
