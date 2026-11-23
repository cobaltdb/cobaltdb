package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A recursive CTE follows MySQL 8.4's rules for its members: several
// recursive members run on the previous iteration's rows (it failed with
// "recursive CTE anchor must be a SELECT statement"), LIMIT over the UNION
// stops the recursion (it ran to the depth limit, 3636), and ORDER BY
// over the UNION (1235) and an aggregating recursive member (3575) are
// refused (they ran to the depth limit).
func TestRecursiveCTEMembers(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT n + 10 FROM r WHERE n < 2) SELECT * FROM r ORDER BY n", "1;2;3;11"},
		{"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT 5 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT * FROM r ORDER BY n", "1;2;5"},
		{"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 4) SELECT * FROM r", "1;2;3;4"},
		{"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 2 OFFSET 3) SELECT * FROM r", "4;5"},
		{"WITH RECURSIVE r (n) AS (SELECT 1 UNION SELECT n FROM r) SELECT * FROM r", "1"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	for q, want := range map[string]string{
		"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT MAX(n) + 1 FROM r) SELECT * FROM r":               "can contain neither aggregation nor window functions in recursive query block",
		"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT ROW_NUMBER() OVER () FROM r) SELECT * FROM r":     "can contain neither aggregation nor window functions in recursive query block",
		"WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r ORDER BY n LIMIT 3) SELECT * FROM r": "ORDER BY over UNION in recursive Common Table Expression",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
