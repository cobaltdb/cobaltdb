package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// CTE execution took no context, so CTE bodies ran without the caller's
// row-level security identity: an aggregate over a CTE summed other users'
// hidden rows (alice saw bob's 9001). CTEs now run under the caller's
// identity, like a plain SELECT.
func TestCTERespectsRowLevelSecurity(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, amount INT)",
		"INSERT INTO docs VALUES (1, 'alice', 10), (2, 'bob', 9001)",
		"ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
		"CREATE POLICY own ON docs FOR SELECT USING (owner = current_user())",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	alice := context.WithValue(ctx, security.RLSUserKey, "alice")
	scalar := func(sql string) string {
		t.Helper()
		rows, err := db.Query(alice, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		if !rows.Next() {
			return "<no row>"
		}
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan %s: %v", sql, err)
		}
		return fmt.Sprint(v)
	}

	cases := []struct{ sql, want string }{
		{"WITH d AS (SELECT amount FROM docs WHERE owner = 'bob') SELECT SUM(amount) FROM d", "<nil>"},
		{"WITH d AS (SELECT amount FROM docs) SELECT SUM(amount) FROM d", "10"},
		{"WITH d AS (SELECT id FROM docs) SELECT COUNT(*) FROM d", "1"},
		{"WITH d AS (SELECT amount FROM docs WHERE owner = 'bob') SELECT amount FROM d", "<no row>"},
	}
	for _, tc := range cases {
		if got := scalar(tc.sql); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.sql, got, tc.want)
		}
	}
}
