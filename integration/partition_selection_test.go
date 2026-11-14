package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestPartitionSelection pins MySQL 8.4's partition selection,
// t PARTITION (p1, ...), which was a parse error: SELECT (alone, aliased,
// joined, LEFT joined), DELETE and UPDATE see only the named partitions'
// rows, INSERT ... PARTITION refuses a row routed elsewhere (1748), an
// unknown partition is 1735 and a table without partitions 1747.
func TestPartitionSelection(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INT, c INT, PRIMARY KEY (id, c)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (20), PARTITION p3 VALUES LESS THAN MAXVALUE)",
		"INSERT INTO t VALUES (1, 1), (2, 12), (3, 25), (4, 5)",
		"CREATE TABLE y (id INT, yr INT) PARTITION BY HASH (yr) PARTITIONS 2",
		"INSERT INTO y VALUES (1, 2020), (2, 2021), (3, 2022)",
		"CREATE TABLE plain (id INT, c INT)",
		"INSERT INTO plain VALUES (1, 1), (2, 12), (3, 7)",
	} {
		mustExec(t, db, ctx, q)
	}
	cases := []struct{ q, want string }{
		{"SELECT id FROM t PARTITION (p1) ORDER BY id", "1;4"},
		{"SELECT id FROM t PARTITION (p1, p3) ORDER BY id", "1;3;4"},
		{"SELECT COUNT(*) FROM t PARTITION (p2)", "1"},
		{"SELECT x.id FROM t PARTITION (p3) AS x", "3"},
		{"SELECT x.id FROM t PARTITION (p3) x WHERE x.c > 0", "3"},
		{"SELECT id FROM y PARTITION (p0) ORDER BY id", "1;3"},
		{"SELECT p.id, t.id FROM plain p JOIN t PARTITION (p1) ON t.c = p.c ORDER BY p.id", "1|1"},
		{"SELECT p.id, t.id FROM plain p LEFT JOIN t PARTITION (p2) ON t.id = p.id ORDER BY p.id", "1|NULL;2|2;3|NULL"},
		{"SELECT COUNT(*) FROM t PARTITION (p1) WHERE id IN (SELECT id FROM t PARTITION (p1))", "2"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}

	mustExec(t, db, ctx, "DELETE FROM t PARTITION (p1) WHERE id > 1")
	mustExec(t, db, ctx, "UPDATE t PARTITION (p3) SET c = 30")
	mustExec(t, db, ctx, "UPDATE t PARTITION (p1) SET c = 9 WHERE id = 3")
	mustExec(t, db, ctx, "INSERT INTO t PARTITION (p1, p2) VALUES (9, 3), (10, 15)")
	if got := rowsToStr(t, db, ctx, "SELECT id, c FROM t ORDER BY id"); got != "1|1;2|12;3|30;9|3;10|15" {
		t.Errorf("rows after DML with PARTITION = %s", got)
	}
	// MySQL's multi-table forms: the selection of the FROM table.
	mustExec(t, db, ctx, "DELETE y FROM y PARTITION (p0) WHERE y.id > 0")
	mustExec(t, db, ctx, "UPDATE y PARTITION (p1) JOIN plain p ON p.id = y.id SET y.id = 20")
	if got := rowsToStr(t, db, ctx, "SELECT id, yr FROM y ORDER BY id"); got != "20|2021" {
		t.Errorf("y after multi-table DML with PARTITION = %s, want 20|2021", got)
	}

	errCases := []struct{ q, want string }{
		{"INSERT INTO t PARTITION (p1) VALUES (11, 15)", "Found a row not matching the given partition set"},
		{"SELECT * FROM t PARTITION (p9)", "Unknown partition 'p9' in table 't'"},
		{"DELETE FROM t PARTITION (nope)", "Unknown partition 'nope' in table 't'"},
		{"SELECT * FROM plain PARTITION (p1)", "PARTITION () clause on non partitioned table"},
		{"INSERT INTO plain PARTITION (p1) VALUES (5, 5)", "PARTITION () clause on non partitioned table"},
	}
	for _, c := range errCases {
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			if strings.HasPrefix(c.q, "SELECT") {
				_, err = db.Query(ctx, c.q)
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: err = %v, want %q", c.q, err, c.want)
			}
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM t"); got != "5" {
		t.Errorf("a refused INSERT ... PARTITION wrote rows: COUNT = %s", got)
	}
	// In a stored procedure body too.
	mustExec(t, db, ctx, "CREATE PROCEDURE drop_p2() BEGIN DELETE FROM t PARTITION (p2); END")
	mustExec(t, db, ctx, "CALL drop_p2()")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM t ORDER BY id"); got != "1;3;9" {
		t.Errorf("after a procedure's DELETE ... PARTITION (p2): ids = %s, want 1;3;9", got)
	}
}

// TestRepartitionTable pins ALTER TABLE ... REMOVE PARTITIONING and ALTER
// TABLE ... PARTITION BY on an existing table (both parse errors before):
// rows and their index entries survive, new rows route by the new layout,
// and the layout survives a reopen.
func TestRepartitionTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rp.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INT, c INT, v VARCHAR(10), PRIMARY KEY (id, c), KEY kv (v)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"INSERT INTO t VALUES (1, 1, 'a'), (2, 12, 'b'), (3, 25, 'c')",
		"ALTER TABLE t REMOVE PARTITIONING",
		"INSERT INTO t VALUES (4, 50, 'd')",
		"CREATE TABLE u (id INT PRIMARY KEY, g INT, KEY kg (g))",
		"INSERT INTO u VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
		"ALTER TABLE u PARTITION BY HASH (id) PARTITIONS 2",
		"INSERT INTO u VALUES (5, 5)",
	} {
		mustExec(t, db, ctx, q)
	}
	check := func(db *engine.DB) {
		t.Helper()
		cases := []struct{ q, want string }{
			{"SELECT id FROM t ORDER BY id", "1;2;3;4"},
			{"SELECT id FROM t WHERE v = 'c'", "3"},
			{"SELECT COUNT(*) FROM information_schema.PARTITIONS WHERE TABLE_NAME = 't' AND PARTITION_NAME IS NOT NULL", "0"},
			{"SELECT id FROM u ORDER BY id", "1;2;3;4;5"},
			{"SELECT id FROM u WHERE g = 4", "4"},
			{"SELECT id FROM u PARTITION (p1) ORDER BY id", "1;3;5"},
			{"SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'u' ORDER BY PARTITION_ORDINAL_POSITION", "p0|2;p1|3"},
		}
		for _, c := range cases {
			if got := rowsToStr(t, db, ctx, c.q); got != c.want {
				t.Errorf("%s = %s, want %s", c.q, got, c.want)
			}
		}
	}
	check(db)
	if _, err := db.Exec(ctx, "ALTER TABLE t REMOVE PARTITIONING"); err == nil || !strings.Contains(err.Error(), "not partitioned") {
		t.Errorf("REMOVE PARTITIONING of a plain table: err = %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check(db)
	mustExec(t, db, ctx, "DELETE FROM u WHERE id = 2")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM u"); got != "4" {
		t.Errorf("after reopen and DELETE, COUNT(u) = %s", got)
	}
}

// TestPartitionTableRowsCountsLiveRows pins information_schema.PARTITIONS
// TABLE_ROWS after deletes: deleted rows' tombstones were counted.
func TestPartitionTableRowsCountsLiveRows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT, c INT, PRIMARY KEY (id, c)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN MAXVALUE)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 40)")
	mustExec(t, db, ctx, "DELETE FROM t WHERE id IN (1, 2)")
	q := "SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 't' ORDER BY PARTITION_ORDINAL_POSITION"
	if got := rowsToStr(t, db, ctx, q); got != "p1|1;p2|1" {
		t.Errorf("%s = %s, want p1|1;p2|1", q, got)
	}
}

// TestLoadDataPartition pins LOAD DATA ... INTO TABLE t PARTITION (p):
// rows routed to the named partitions load, a row routed elsewhere fails
// the statement with 1748 and loads nothing (it was a parse error).
func TestLoadDataPartition(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "ld.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT, c INT, PRIMARY KEY (id, c)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN MAXVALUE)")
	dir := t.TempDir()
	good, bad := filepath.Join(dir, "good.tsv"), filepath.Join(dir, "bad.tsv")
	if err := os.WriteFile(good, []byte("1\t1\n2\t5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, []byte("3\t3\n4\t50\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "LOAD DATA LOCAL INFILE '"+good+"' INTO TABLE t PARTITION (p1)")
	if _, err := db.Exec(ctx, "LOAD DATA LOCAL INFILE '"+bad+"' INTO TABLE t PARTITION (p1)"); err == nil || !strings.Contains(err.Error(), "Found a row not matching the given partition set") {
		t.Errorf("LOAD DATA of a row outside PARTITION (p1): err = %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM t ORDER BY id"); got != "1;2" {
		t.Errorf("ids = %s, want 1;2", got)
	}
}
