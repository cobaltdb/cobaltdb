package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// RANGE BETWEEN INTERVAL n unit PRECEDING/FOLLOWING (rolling windows over
// dates) was a parse error. Expected values are MySQL 8.4's.
func TestWindowRangeInterval(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE sa (id INT PRIMARY KEY, d DATE, qty INT)")
	mustExec(t, db, ctx, "INSERT INTO sa VALUES (1,'2024-01-01',2),(2,'2024-01-02',1),(3,'2024-01-01',5),(4,'2024-01-03',1),(5,'2024-01-03',4),(6,'2024-01-04',1)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT SUM(qty) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM sa ORDER BY id", "7;8;7;6;6;6"},
		{"SELECT SUM(qty) OVER (ORDER BY d DESC RANGE BETWEEN CURRENT ROW AND INTERVAL 1 DAY FOLLOWING) FROM sa ORDER BY id", "7;8;7;6;6;6"},
		{"SELECT COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING) FROM sa ORDER BY id", "5;6;5;6;6;6"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
