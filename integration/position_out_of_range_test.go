package integration

import (
	"context"
	"testing"
)

// TestPositionOutOfRangeWording pins MySQL 8.4's messages for a GROUP BY or
// ORDER BY position past the select list: 1054 "Unknown column 'n' in
// 'group statement'" / "... in 'order clause'" (the engine's own wording
// went out as 1105).
func TestPositionOutOfRangeWording(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE o9 (a INT)")
	for q, want := range map[string]string{
		"SELECT a FROM o9 GROUP BY 3": "Unknown column '3' in 'group statement'",
		"SELECT a FROM o9 ORDER BY 4": "Unknown column '4' in 'order clause'",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || err.Error() != want {
			t.Errorf("%s: err = %v, want %q", q, err, want)
		}
	}
}
