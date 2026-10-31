package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ENUM columns sorted alphabetically; MySQL sorts them by the position of
// the value in the declaration (pending < active < done). Expected values
// are MySQL 8.4's.
func TestEnumOrderByPosition(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE en (id INT PRIMARY KEY, st ENUM('pending','active','done') NOT NULL, n INT)")
	mustExec(t, db, ctx, "CREATE INDEX ix_st ON en (st)")
	mustExec(t, db, ctx, "INSERT INTO en VALUES (1,'done',1),(2,'pending',2),(3,'active',3),(4,'pending',4)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT id, st FROM en ORDER BY st, id", "2|pending;4|pending;3|active;1|done"},
		{"SELECT id FROM en ORDER BY st DESC, id", "1;3;2;4"},
		{"SELECT id FROM en ORDER BY st LIMIT 2", "2;4"},
		{"SELECT DISTINCT st FROM en ORDER BY st", "pending;active;done"},
		{"SELECT st, COUNT(*) FROM en GROUP BY st ORDER BY st", "pending|2;active|1;done|1"},
		{"SELECT st, COUNT(*) FROM en GROUP BY st ORDER BY st DESC", "done|1;active|1;pending|2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
