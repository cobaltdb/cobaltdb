package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// GROUP BY ... WITH ROLLUP was a parse error. Expected rows (and their
// order) are MySQL 8.4's.
func TestGroupByWithRollup(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (city VARCHAR(10), status VARCHAR(10), amt INT)")
	mustExec(t, db, ctx, "INSERT INTO r VALUES ('Paris','paid',10),('Paris','new',20),('Rome','paid',5),('Rome','paid',15),(NULL,'void',100)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT city, status, COUNT(*), SUM(amt) FROM r GROUP BY city, status WITH ROLLUP",
			"NULL|void|1|100;NULL|NULL|1|100;Paris|new|1|20;Paris|paid|1|10;Paris|NULL|2|30;Rome|paid|2|20;Rome|NULL|2|20;NULL|NULL|5|150"},
		{"SELECT city, SUM(amt) AS s FROM r GROUP BY city WITH ROLLUP HAVING s > 20", "NULL|100;Paris|30;NULL|150"},
		{"SELECT city, SUM(amt) AS s FROM r GROUP BY city WITH ROLLUP ORDER BY s DESC", "NULL|150;NULL|100;Paris|30;Rome|20"},
		{"SELECT city, status, GROUPING(city), GROUPING(status), COUNT(*) FROM r GROUP BY city, status WITH ROLLUP LIMIT 4",
			"NULL|void|0|0|1;NULL|NULL|0|1|1;Paris|new|0|0|1;Paris|paid|0|0|1"},
		{"SELECT COALESCE(city, 'ALL'), SUM(amt) FROM r WHERE amt < 50 GROUP BY city WITH ROLLUP", "Paris|30;Rome|20;ALL|50"},
		{"SELECT city, SUM(amt) FROM r WHERE amt > 1000 GROUP BY city WITH ROLLUP", ""},
		{"SELECT city AS c, SUM(amt) FROM r WHERE city IS NOT NULL GROUP BY 1 WITH ROLLUP", "Paris|30;Rome|20;NULL|50"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s\n got  %q\n want %q", tc.sql, got, tc.want)
		}
	}
	rows, err := db.Query(ctx, "SELECT city, COUNT(*) FROM r GROUP BY city WITH ROLLUP")
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 2 || cols[0] != "city" || cols[1] != "COUNT(*)" {
		t.Errorf("columns %q", cols)
	}
	_ = rows.Close()
}
