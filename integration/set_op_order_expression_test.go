package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A set operation may be ordered by an expression over its result columns,
// including a correlated subquery, as in MySQL (Flarum's discussion list:
// `(...) UNION (...) ORDER BY is_sticky AND NOT EXISTS (SELECT 1 FROM
// discussion_user s WHERE s.discussion_id = id ...) DESC, last_posted_at
// DESC LIMIT 21`). It failed with "ORDER BY of a set operation must name
// a result column or position", top level, in derived tables, IN
// subqueries and CTEs.
func TestSetOperationOrderByExpression(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE d (id INT PRIMARY KEY, is_sticky INT, lp INT, last_posted_at INT)",
		"CREATE TABLE du (discussion_id INT, user_id INT, n INT)",
		"INSERT INTO d VALUES (1,1,5,10),(2,0,3,20),(3,1,7,30),(4,0,1,40)",
		"INSERT INTO du VALUES (1, 9, 9)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"(SELECT id FROM d WHERE is_sticky = 0 LIMIT 21) UNION (SELECT id FROM d WHERE is_sticky = 1 LIMIT 21) ORDER BY id IN (1, 3) AND NOT EXISTS (SELECT 1 FROM du AS s WHERE s.discussion_id = id AND s.user_id = 9) DESC, id DESC LIMIT 21", "3;4;2;1"},
		{"SELECT id FROM d UNION SELECT id + 10 FROM d ORDER BY id % 3, id DESC LIMIT 5", "12;3;13;4;1"},
		{"SELECT * FROM ((SELECT id FROM d WHERE is_sticky = 0) UNION (SELECT id FROM d WHERE is_sticky = 1) ORDER BY id % 2 DESC, id DESC LIMIT 3) x", "3;1;4"},
		{"WITH c AS (SELECT id, lp FROM d WHERE is_sticky = 0 UNION SELECT id, lp FROM d WHERE is_sticky = 1 ORDER BY lp * 2, id LIMIT 2) SELECT id FROM c", "4;2"},
		{"SELECT id FROM d WHERE id IN (SELECT id FROM d WHERE is_sticky = 0 UNION SELECT id FROM d WHERE is_sticky = 1 ORDER BY id + 0 DESC) ORDER BY id", "1;2;3;4"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
