package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTASTemporalColumnTypes pins that CREATE TABLE ... SELECT gives a
// column computed by a date/time expression (NOW(), CURDATE(), d + INTERVAL
// 1 DAY) MySQL's DATETIME, DATE or TIME type, so the new table keeps date
// semantics; such columns were TEXT.
func TestCTASTemporalColumnTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (id INT PRIMARY KEY, d DATE, ts DATETIME)")
	mustExec(t, db, ctx, "INSERT INTO s VALUES (1, '2024-01-01', '2024-01-01 10:00:00')")
	mustExec(t, db, ctx, "CREATE TABLE c1 SELECT NOW() AS now1, CURDATE() AS cd, d + INTERVAL 1 DAY AS d1, TIME(ts) AS t1, DATE(ts) AS dt FROM s")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"types", "SELECT GROUP_CONCAT(COLUMN_NAME, ':', DATA_TYPE ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'c1'",
			"now1:datetime,cd:date,d1:date,t1:time,dt:date"},
		{"date arithmetic still works", "SELECT d1 + INTERVAL 1 DAY FROM c1", "2024-01-03"},
	})
}
