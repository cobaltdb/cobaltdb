package integration

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A set operation column of string literals compares under the
// connection's collation, as in MySQL: 'a' UNION 'A' is one row when the
// default collation is case-insensitive (it was two).
func TestUnionOfLiteralsUsesDefaultCollation(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := t.Context()
	for _, tc := range []struct{ sql, want string }{
		{"SELECT 'a' UNION SELECT 'A'", "a"},
		{"SELECT COUNT(*) FROM (SELECT 'a' UNION SELECT 'A') t", "1"},
		{"SELECT 'a' INTERSECT SELECT 'A'", "a"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
