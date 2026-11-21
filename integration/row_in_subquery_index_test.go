package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRowInSubqueryIndex pins (a, b) [NOT] IN (SELECT x, y ...) over a
// cached result large enough to be indexed: the rows are keyed by the
// column with the most distinct values (keyed by the first, a row was
// compared with every row sharing its first value: 1 s at 20,000 rows),
// and NULLs keep MySQL 8.4's three-valued results (taken from MySQL; the
// extra rows match nothing and change none of them).
func TestRowInSubqueryIndex(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ri_o (id INT PRIMARY KEY, shop INT, no INT)")
	mustExec(t, db, ctx, "CREATE TABLE ri_l (id INT PRIMARY KEY, shop INT, ord INT)")
	mustExec(t, db, ctx, "INSERT INTO ri_o VALUES (1,1,10),(2,1,11),(3,2,10),(4,NULL,10),(5,3,NULL),(6,4,40)")
	mustExec(t, db, ctx, "INSERT INTO ri_l VALUES (1,1,10),(2,2,10),(3,NULL,11),(4,3,30),(5,4,NULL)")
	for i := 0; i < 100; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO ri_l VALUES (%d, %d, %d)", 100+i, 100+i%3, 1000+i))
	}
	q := "SELECT id, (shop, no) IN (SELECT shop, ord FROM ri_l), (shop, no) NOT IN (SELECT shop, ord FROM ri_l) FROM ri_o ORDER BY id"
	if got := rowsToStr(t, db, ctx, q); got != "1|true|false;2|NULL|NULL;3|true|false;4|NULL|NULL;5|NULL|NULL;6|NULL|NULL" {
		t.Errorf("%s = %s", q, got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ri_o WHERE (shop, no) IN (SELECT shop, ord FROM ri_l)"); got != "2" {
		t.Errorf("IN count = %s, want 2", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ri_o WHERE (shop, no) NOT IN (SELECT shop, ord FROM ri_l)"); got != "0" {
		t.Errorf("NOT IN count = %s, want 0", got)
	}
}
