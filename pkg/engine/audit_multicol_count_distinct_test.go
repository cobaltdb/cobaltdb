package engine

import (
	"context"
	"testing"
)

// TestMultiColumnCountDistinct verifies COUNT(DISTINCT a, b, ...) counts
// distinct *tuples* over all argument expressions, excluding any row where
// one of the arguments is NULL. A prior bug evaluated only the first argument
// (aggregateArgs[0]) in collectAggregateInput, so the 2nd+ columns were
// silently ignored and the count collapsed to COUNT(DISTINCT a).
func TestMultiColumnCountDistinct(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, a INTEGER, b INTEGER)")
	// Distinct (a,b) pairs overall (non-NULL): (1,1),(1,2),(9,9) => 3.
	// Rows 4 and 5 each have a NULL argument and must be excluded.
	mustExec(t, db, "INSERT INTO t VALUES (1,1,1,1),(2,1,1,2),(3,1,1,1),(4,1,NULL,5),(5,1,2,NULL)")
	mustExec(t, db, "INSERT INTO t VALUES (6,2,9,9),(7,2,9,9)")

	scan := func(sql string) int64 {
		var v int64
		if err := db.QueryRow(ctx, sql).Scan(&v); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return v
	}

	if got := scan("SELECT COUNT(DISTINCT a, b) FROM t"); got != 3 {
		t.Errorf("COUNT(DISTINCT a, b) = %d, want 3", got)
	}
	// Single-column form must be unaffected.
	if got := scan("SELECT COUNT(DISTINCT a) FROM t"); got != 3 { // a in {1,2,9}
		t.Errorf("COUNT(DISTINCT a) = %d, want 3", got)
	}
	// Argument order does not change the distinct-tuple count.
	if got := scan("SELECT COUNT(DISTINCT b, a) FROM t"); got != 3 {
		t.Errorf("COUNT(DISTINCT b, a) = %d, want 3", got)
	}

	// Grouped: g=1 has distinct (a,b) {(1,1),(1,2)} = 2; g=2 has {(9,9)} = 1.
	rows := queryRows(t, db, "SELECT g, COUNT(DISTINCT a, b) FROM t GROUP BY g ORDER BY g")
	if len(rows) != 2 {
		t.Fatalf("grouped result has %d rows, want 2: %v", len(rows), rows)
	}
	if c := rows[0][1]; toInt64(c) != 2 {
		t.Errorf("g=1 COUNT(DISTINCT a, b) = %v, want 2", c)
	}
	if c := rows[1][1]; toInt64(c) != 1 {
		t.Errorf("g=2 COUNT(DISTINCT a, b) = %v, want 1", c)
	}
}

// Direct projections and aggregates inside expressions take different paths
// over a derived table. Both must count complete non-NULL tuples.
func TestMultiColumnCountDistinctDerived(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()

	const pairs = "(SELECT 1 AS a, 10 AS b UNION ALL SELECT 1, 20) t"
	const counts = "SELECT COUNT(DISTINCT a, b), COUNT(DISTINCT a, b) + 0 FROM "
	for _, tc := range []struct {
		name string
		sql  string
		want int64
	}{
		{"different second column", counts + pairs, 2},
		{"null second column", counts + "(SELECT 1 AS a, 10 AS b UNION ALL SELECT 2, NULL) t", 1},
		{"no complete tuple", counts + "(SELECT 1 AS a, NULL AS b) t", 0},
		{"argument order", "SELECT COUNT(DISTINCT a, b), COUNT(DISTINCT b, a) FROM " + pairs, 2},
		{"duplicate tuple", counts + "(SELECT 1 AS a, 10 AS b UNION ALL SELECT 1, 10) t", 1},
		{"grouped", counts + pairs + " GROUP BY a", 2},
		{"third column", "SELECT COUNT(DISTINCT a, b, c), COUNT(DISTINCT a, b, c) + 0 " +
			"FROM (SELECT 1 AS a, 10 AS b, 9 AS c UNION ALL SELECT 1, 10, 8) t", 2},
		{"single column", "SELECT COUNT(DISTINCT a), COUNT(DISTINCT a) + 0 FROM " + pairs, 1},
		{"empty input", counts + pairs + " WHERE 1 = 0", 0},
		{"null first column", counts + "(SELECT NULL AS a, 10 AS b UNION ALL SELECT 1, 20) t", 1},
		{"filtered", "SELECT COUNT(DISTINCT a, b) FILTER (WHERE b < 30), " +
			"COUNT(DISTINCT a, b) FILTER (WHERE b < 30) + 0 " +
			"FROM (SELECT 1 AS a, 10 AS b UNION ALL SELECT 1, 20 UNION ALL SELECT 1, 30) t", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := queryRows(t, db, tc.sql)
			if len(rows) != 1 || len(rows[0]) != 2 || toInt64(rows[0][0]) != tc.want || toInt64(rows[0][1]) != tc.want {
				t.Fatalf("%s: got %v, want [[%d %d]]", tc.sql, rows, tc.want, tc.want)
			}
		})
	}

	t.Run("second column collation", func(t *testing.T) {
		rows := queryRows(t, db, "SELECT COUNT(DISTINCT a, b COLLATE utf8mb4_0900_ai_ci), "+
			"COUNT(DISTINCT a, b COLLATE utf8mb4_bin) FROM (SELECT 1 AS a, 'A' AS b UNION ALL SELECT 1, 'a') t")
		if len(rows) != 1 || len(rows[0]) != 2 || toInt64(rows[0][0]) != 1 || toInt64(rows[0][1]) != 2 {
			t.Fatalf("got %v, want [[1 2]]", rows)
		}
	})
}

func toInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	default:
		return -1
	}
}
