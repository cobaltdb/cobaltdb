package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAggregateAroundWindowOfAggregate pins MySQL 8.4's share-of-total
// shape over groups: SUM(v) * 100 / SUM(SUM(v)) OVER () (and COUNT(*) next
// to SUM(COUNT(*)) OVER ()). The aggregate outside the window was
// evaluated on the result row and the whole expression was NULL.
func TestAggregateAroundWindowOfAggregate(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, grp CHAR(1), val INT)")
	mustExec(t, db, ctx, "INSERT INTO w VALUES (1,'a',10),(2,'a',20),(3,'a',NULL),(4,'b',5),(5,'b',5),(6,'b',15)")
	q := "SELECT grp, SUM(val) * 100 / SUM(SUM(val)) OVER (), COUNT(*) * 10 + SUM(COUNT(*)) OVER () FROM w GROUP BY grp ORDER BY grp"
	if got, want := rowsToStr(t, db, ctx, q), "a|54.54545454545455|36;b|45.45454545454545|36"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
