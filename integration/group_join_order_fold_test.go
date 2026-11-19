package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGroupedJoinOrderByFolds pins ORDER BY of a grouped join over a
// case- and accent-insensitive column to MySQL's order: GROUP BY a.name
// ORDER BY a.name sorted the groups by bytes ('Zoë' before 'Çiğdem'), as
// the single-table path did not.
func TestGroupedJoinOrderByFolds(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ga (id INT PRIMARY KEY, name VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)")
	mustExec(t, db, ctx, "CREATE TABLE gb (id INT PRIMARY KEY, nm VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, tag VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO ga VALUES (1,'Ali'),(3,'Çiğdem'),(5,'Zoë'),(6,'beta')")
	mustExec(t, db, ctx, "INSERT INTO gb VALUES (1,'ali','t1'),(2,'ÇİĞDEM','t2'),(3,'zoe','t3')")
	want := "Ali|t1;beta|NULL;Çiğdem|t2;Zoë|t3"
	if got := rowsToStr(t, db, ctx, "SELECT a.name, GROUP_CONCAT(b.tag) FROM ga a LEFT JOIN gb b ON b.nm = a.name GROUP BY a.name ORDER BY a.name"); got != want {
		t.Errorf("grouped join order\n got  %s\n want %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a.name, COUNT(b.id) FROM ga a JOIN gb b ON b.nm = a.name GROUP BY a.name ORDER BY a.name DESC"); got != "Zoë|1;Çiğdem|1;Ali|1" {
		t.Errorf("grouped join order DESC = %s", got)
	}
}
