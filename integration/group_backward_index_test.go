package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// GROUP BY columns leading an index with ORDER BY those columns DESC is a
// backward index scan in MySQL: each group meets its rows in descending
// key order. That order decides floating sums (0.3 + 0.2 + 0.1 is 0.6,
// 0.1 + 0.2 + 0.3 is 0.6000000000000001), STD/VARIANCE digits,
// GROUP_CONCAT without ORDER BY and which spelling a case-insensitive
// group shows; Superset sorts its charts so. A WHERE on another key's
// column reads that key's range instead. Results copied from MySQL 8.4.
func TestGroupByBackwardIndexScanOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE gbw (id INT PRIMARY KEY, g VARCHAR(5) COLLATE utf8mb4_0900_ai_ci, h INT, v DOUBLE, KEY (g, h))",
		"INSERT INTO gbw VALUES (1, 'a', 1, 0.1), (2, 'a', 2, 0.2), (3, 'A', 3, 0.3), (4, 'b', 1, 0.3), (5, 'B', 1, 0.2), (6, 'b', 2, 0.1)",
	} {
		mustExec(t, db, ctx, q)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT g, SUM(v), GROUP_CONCAT(id) FROM gbw GROUP BY g ORDER BY g DESC", "b|0.6000000000000001|6,5,4;A|0.6|3,2,1"},
		{"SELECT g, SUM(v), GROUP_CONCAT(id) FROM gbw GROUP BY g ORDER BY g", "a|0.6000000000000001|1,2,3;b|0.6|4,5,6"},
		{"SELECT g AS k, SUM(v) FROM gbw WHERE v > 0 GROUP BY k ORDER BY k DESC", "b|0.6000000000000001;A|0.6"},
		{"SELECT g, h, SUM(v) FROM gbw GROUP BY g, h ORDER BY g DESC, h DESC", "b|2|0.1;B|1|0.5;A|3|0.3;a|2|0.2;a|1|0.1"},
		{"SELECT g, SUM(v) FROM gbw WHERE id > 0 GROUP BY g ORDER BY g DESC", "b|0.6;a|0.6000000000000001"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
