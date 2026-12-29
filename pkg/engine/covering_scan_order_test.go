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
		"CREATE TABLE c4 (k INT PRIMARY KEY, a INT, KEY ka (a))",
		"INSERT INTO c4 VALUES (1,5),(2,3),(3,9),(4,1),(5,NULL)",
		"CREATE TABLE c5 (id INT PRIMARY KEY, c0 INT NOT NULL, c1 SMALLINT, c2 BIGINT NOT NULL, c3 TINYINT, KEY k0 (c1), KEY k1 (c3, c2), KEY k2 (c3, c1))",
		"INSERT INTO c5 VALUES (1, 0, 4, -3, 0), (2, 1, 2, 1, 0), (3, 1, 1, 9, 1), (4, -1, 4, -3, 0), (5, -1, NULL, 1, 1), (6, 3, 2, 1, 0), (7, 100, 4, 9, 1), (8, 1, 1, 1, -1)",
		"CREATE TABLE ci (n INT AUTO_INCREMENT PRIMARY KEY, v INT)",
		// An INSERT ... SELECT source reads in the covering order too,
		// streamed (no triggers) or not (ON DUPLICATE KEY UPDATE).
		"INSERT INTO ci (v) SELECT a FROM c4 WHERE a IS NOT NULL",
		"INSERT INTO ci (v) SELECT k FROM c4 ON DUPLICATE KEY UPDATE v = 0",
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
		{"SELECT * FROM c4", "5,<nil> 4,1 2,3 1,5 3,9"},                      // ka holds every column with the key
		{"SELECT * FROM cv", "1,3,a,0.1 2,1,b,0.2 3,<nil>,c,0.3 4,2,d,0.001 5,1,e,7 6,3,f,<nil> 7,2,g,0.7 8,1,h,2.5"},
		{"SELECT GROUP_CONCAT(v ORDER BY n) FROM ci", "1,3,5,9,5,4,2,1,3"},
		// Of two keys leading with c3, the range of the one covering the
		// statement.
		{"SELECT GROUP_CONCAT(c2) FROM c5 WHERE c3 < 1", "1,-3,-3,1,1"},
		{"SELECT GROUP_CONCAT(c1) FROM c5 WHERE c3 < 1", "1,2,2,4,4"},
		// Query blocks of their own read through the index too: derived
		// tables, CTEs, set operation branches, scalar subqueries.
		{"SELECT * FROM (SELECT id FROM cv) d", "3 2 5 8 4 7 1 6"},
		{"SELECT d.id FROM (SELECT id FROM cv LIMIT 3) d", "3 2 5"},
		{"WITH w AS (SELECT id FROM cv) SELECT * FROM w", "3 2 5 8 4 7 1 6"},
		{"SELECT * FROM (SELECT id FROM cv UNION ALL SELECT 100) d", "3 2 5 8 4 7 1 6 100"},
		{"SELECT (SELECT GROUP_CONCAT(id) FROM cv), (SELECT id FROM cv LIMIT 1)", "3,2,5,8,4,7,1,6,3"},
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

// A GROUP BY MySQL groups through an index meets its rows in the index's
// order (a descending part's groups last value first); one it groups in a
// temporary table reads the covering index, which orders the groups' first
// appearance and GROUP_CONCAT; a sort-based one sorts what the covering
// index scan gives; a GROUP BY of a unique key without aggregates is
// dropped. Answers from MySQL 8.4.
func TestGroupByIndexReadOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE g1 (id INT PRIMARY KEY, c0 BIGINT NOT NULL, c1 BIGINT, c2 BIGINT NOT NULL, c3 SMALLINT, KEY k0 (c1), KEY k1 (c2, c0), KEY k2 (c2, c3))",
		"INSERT INTO g1 VALUES (1, 1, 9, 1, 4), (2, 9, -3, 9, 4), (3, -3, NULL, 5, 2), (4, -3, -3, 9, 2), (5, 9, NULL, 9, NULL), (6, 5, NULL, 5, 2), (7, -3, 9, 5, 1), (8, 1, -3, 9, 4), (9, -3, 9, -3, 1), (10, -3, 1, 1, 1)",
		"CREATE TABLE g2 (id INT PRIMARY KEY, c0 SMALLINT, c2 DOUBLE NOT NULL, c3 SMALLINT, KEY k0 (c2 DESC, c0))",
		"INSERT INTO g2 VALUES (1, 1, 0.1, 3), (2, 2, -1e3, 1), (3, 0, 7, 2), (4, 5, 0.1, 9), (5, NULL, 7, 4)",
		"CREATE TABLE g3 (id INT PRIMARY KEY, c1 BIGINT, c2 BIGINT, c3 BIGINT, KEY k1 (c3, c1))",
		"INSERT INTO g3 VALUES (1, 5, 1, 1), (2, 9, -3, 9), (3, 1, 1, 9), (4, -2, 9, 9)",
		"CREATE TABLE g4 (id INT PRIMARY KEY, c0 VARCHAR(8) NOT NULL, c2 TINYINT NOT NULL, KEY k0 (c0))",
		"INSERT INTO g4 VALUES (1, 'q', 1), (2, 'b', 2), (3, 'z', 0), (4, 'a', 5), (5, 'b', 1)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ q, want string }{
		{"SELECT c3, MIN(id) FROM g1 GROUP BY c3", "1,7 4,1 2,3 <nil>,5"}, // temporary table over k2
		{"SELECT c3, COUNT(*) FROM g1 GROUP BY c3", "1,3 4,3 2,3 <nil>,1"},
		{"SELECT c0, GROUP_CONCAT(id) FROM g1 GROUP BY c0", "-3,9,10,3,7,4 1,1,8 5,6 9,2,5"}, // sorted k1 scan
		{"SELECT c2, MIN(id) FROM g2 GROUP BY c2", "7,3 0.1,1 -1000,2"},                      // descending k0
		{"SELECT c2, GROUP_CONCAT(c0) FROM g2 GROUP BY c2", "7,0 0.1,1,5 -1000,2"},
		{"SELECT c3, GROUP_CONCAT(c1) FROM g3 GROUP BY c3", "1,5 9,-2,1,9"}, // k1's c1 order
		{"SELECT id, c0 FROM g4 GROUP BY id", "4,a 2,b 5,b 1,q 3,z"},        // dropped: k0's order
		{"SELECT id, COUNT(*) FROM g4 GROUP BY id", "1,1 2,1 3,1 4,1 5,1"},
		{"SELECT c0, id FROM g4 GROUP BY c0, id", "a,4 b,2 b,5 q,1 z,3"},
	}
	for _, c := range cases {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}

// An ORDER BY that a covering index leading with its columns serves is
// read in that index's order, so ties follow its other columns and the
// primary key (all reversed for a backward scan); without a covering
// index MySQL sorts the table's rows. Answers from MySQL 8.4.
func TestOrderByCoveringIndexTies(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE ob (id INT PRIMARY KEY, c2 INT, c3 TINYINT, c4 DATE, v VARCHAR(5), KEY k1 (c4, c3))",
		"INSERT INTO ob VALUES (1, 1, 5, '2025-12-31', 'a'), (2, 2, 9, '2024-01-01', 'b'), (3, 3, 1, NULL, 'c'), (4, 4, 3, '2023-05-05', 'd'), (5, 5, 4, '2023-05-05', 'e'), (6, 6, 2, '2024-01-01', 'f')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ q, want string }{
		{"SELECT c4, id FROM ob ORDER BY c4", "<nil>,3 2023-05-05,4 2023-05-05,5 2024-01-01,6 2024-01-01,2 2025-12-31,1"},
		{"SELECT c4, id FROM ob ORDER BY c4 DESC", "2025-12-31,1 2024-01-01,2 2024-01-01,6 2023-05-05,5 2023-05-05,4 <nil>,3"},
		{"SELECT c4, id FROM ob WHERE c4 > '2000-01-01' ORDER BY c4", "2023-05-05,4 2023-05-05,5 2024-01-01,6 2024-01-01,2 2025-12-31,1"},
		{"SELECT c4, v FROM ob ORDER BY c4", "<nil>,c 2023-05-05,d 2023-05-05,e 2024-01-01,b 2024-01-01,f 2025-12-31,a"}, // not covered
		{"SELECT c4 AS x, id FROM ob ORDER BY x", "<nil>,3 2023-05-05,4 2023-05-05,5 2024-01-01,6 2024-01-01,2 2025-12-31,1"},
		{"SELECT DISTINCT c4 FROM ob ORDER BY c4 DESC", "2025-12-31 2024-01-01 2023-05-05 <nil>"},
	}
	for _, c := range cases {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}
