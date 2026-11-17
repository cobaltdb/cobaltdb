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

// TestWindowOrderedByGroupExpression pins MySQL 8.4's running total over
// groups keyed by an expression: SUM(SUM(sal)) OVER (ORDER BY
// YEAR(hired)) with GROUP BY YEAR(hired). The window's ORDER BY had no
// table row to evaluate on, so every group was a peer and got the total.
func TestWindowOrderedByGroupExpression(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE emp2 (id INT PRIMARY KEY, dept VARCHAR(5), sal INT, hired DATE)")
	mustExec(t, db, ctx, "INSERT INTO emp2 VALUES (1,'a',100,'2020-01-01'),(2,'a',200,'2021-01-01'),(3,'b',150,'2020-06-01'),(4,'b',150,'2022-01-01'),(5,'c',300,'2019-01-01')")
	for q, want := range map[string]string{
		"SELECT YEAR(hired) y, SUM(SUM(sal)) OVER (ORDER BY YEAR(hired)) FROM emp2 GROUP BY y ORDER BY y":                                    "2019|300;2020|550;2021|750;2022|900",
		"SELECT YEAR(e.hired) y, SUM(SUM(e.sal)) OVER (ORDER BY YEAR(e.hired)) FROM emp2 e JOIN emp2 f ON f.id = e.id GROUP BY y ORDER BY y": "2019|300;2020|550;2021|750;2022|900",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
