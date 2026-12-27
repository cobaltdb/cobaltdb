package engine

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Without ORDER BY, MySQL reads a single-table SELECT whose columns a
// secondary index holds (with the primary key) through that index, so the
// rows come in its order, ties by primary key; the index is the covering
// one with the shortest key. Ungrouped aggregates whose value depends on
// the order (GROUP_CONCAT, floating sums, VARIANCE) meet their rows so
// too. Answers from MySQL 8.4.
func TestCoveringIndexScanOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE cv (id INT PRIMARY KEY, g INT, h VARCHAR(5), f DOUBLE, KEY kg (g), KEY kf (f))",
		"INSERT INTO cv VALUES (1,3,'a',0.1),(2,1,'b',0.2),(3,NULL,'c',0.3),(4,2,'d',1e-3),(5,1,'e',7),(6,3,'f',NULL),(7,2,'g',0.7),(8,1,'h',2.5)",
		"CREATE TABLE c2 (id INT PRIMARY KEY, a VARCHAR(10), b INT, c INT, KEY ka (a), KEY kbc (b, c)) COLLATE utf8mb4_0900_ai_ci",
		"INSERT INTO c2 VALUES (1,'b',2,9),(2,'A',1,5),(3,'a',2,1),(4,NULL,1,7),(5,'C',NULL,3),(6,'B',2,1),(7,'é',1,5),(8,'e',3,0)",
		"CREATE TABLE c3 (id INT PRIMARY KEY, x BIGINT, y SMALLINT NOT NULL, z INT, KEY kx (x), KEY ky (y), UNIQUE KEY uz (z))",
		"INSERT INTO c3 VALUES (1,5,3,30),(2,4,2,10),(3,6,1,20),(4,1,3,NULL)",
		"CREATE VIEW vv AS SELECT id, g FROM cv",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ q, want string }{
		{"SELECT g FROM cv", "<nil> 1 1 1 2 2 3 3"},
		{"SELECT id FROM cv", "3 2 5 8 4 7 1 6"}, // kg: shorter than kf
		{"SELECT h FROM cv", "a b c d e f g h"},  // no covering index: table order
		{"SELECT GROUP_CONCAT(id, ':', g) FROM cv", "2:1,5:1,8:1,4:2,7:2,1:3,6:3"},
		{"SELECT SUM(f), GROUP_CONCAT(f) FROM cv", "10.801,0.001,0.1,0.2,0.3,0.7,2.5,7"},
		{"SELECT GROUP_CONCAT(g) FROM cv WHERE g > 1", "2,2,3,3"},
		{"SELECT GROUP_CONCAT(g) FROM cv WHERE id > 3", "2,1,3,2,1"}, // a primary key range
		{"SELECT a FROM c2", "<nil> A a b B C é e"},
		{"SELECT id, c FROM c2 WHERE b >= 2", "3,1 6,1 1,9 8,0"},
		{"SELECT a FROM c2 LIMIT 2, 3", "a b B"},
		{"SELECT GROUP_CONCAT(c) FROM c2 WHERE b = 1", "5,5,7"},
		{"SELECT id FROM c3", "3 2 1 4"}, // ky: SMALLINT NOT NULL is the shortest
		{"SELECT id, z FROM c3", "4,<nil> 2,10 3,20 1,30"},
		{"SELECT DISTINCT g FROM cv", "<nil> 1 2 3"},
		{"SELECT DISTINCT id FROM cv", "3 2 5 8 4 7 1 6"},
		{"SELECT id FROM vv", "3 2 5 8 4 7 1 6"}, // the merged view
		{"SELECT GROUP_CONCAT(id) FROM vv", "3,2,5,8,4,7,1,6"},
		{"SELECT id, g FROM cv WHERE g IS NULL OR g = 2", "3,<nil> 4,2 7,2"}, // ref_or_null: not followed
	}
	for _, c := range cases {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	defer catalog.SetCoveringScanOrder(false)()
	if got := queryRowsText(t, db, ctx, "SELECT g FROM cv"); got != "3 1 <nil> 2 1 3 2 1" {
		t.Errorf("turned off: got %q", got)
	}
}
