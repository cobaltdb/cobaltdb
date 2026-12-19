package catalog

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func newPartitionTestCatalog(t *testing.T) *Catalog {
	t.Helper()
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(256, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	return New(tree, pool, nil)
}

func execPartitionSQL(t *testing.T, c *Catalog, sql string, args ...interface{}) {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := stmt.(type) {
	case *query.CreateTableStmt:
		if err := c.CreateTable(s); err != nil {
			t.Fatalf("CreateTable(%q): %v", sql, err)
		}
	case *query.CreateIndexStmt:
		if err := c.CreateIndex(s); err != nil {
			t.Fatalf("CreateIndex(%q): %v", sql, err)
		}
	case *query.InsertStmt:
		if _, _, err := c.Insert(nil, s, args); err != nil {
			t.Fatalf("Insert(%q): %v", sql, err)
		}
	case *query.UpdateStmt:
		if _, _, err := c.Update(nil, s, args); err != nil {
			t.Fatalf("Update(%q): %v", sql, err)
		}
	case *query.DeleteStmt:
		if _, _, err := c.Delete(nil, s, args); err != nil {
			t.Fatalf("Delete(%q): %v", sql, err)
		}
	default:
		t.Fatalf("unexpected stmt %T for %q", stmt, sql)
	}
}

func queryPartitionSQL(t *testing.T, c *Catalog, sql string, args ...interface{}) [][]interface{} {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	sel, ok := stmt.(*query.SelectStmt)
	if !ok {
		t.Fatalf("expected SelectStmt for %q, got %T", sql, stmt)
	}
	_, rows, err := c.Select(sel, args)
	if err != nil {
		t.Fatalf("Select(%q): %v", sql, err)
	}
	return rows
}

func assertPrunedParts(t *testing.T, c *Catalog, sql string, args []interface{}, want []string) {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	sel := stmt.(*query.SelectStmt)
	c.mu.RLock()
	tbl := c.tables[sel.From.Name]
	_, got, _ := c.prunePartitionTreeNames(tbl, sel.From.Alias, sel.Where, args)
	c.mu.RUnlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("prune(%q, args=%v) = %v, want %v", sql, args, got, want)
	}
}

func TestPartitionPruningRange(t *testing.T) {
	c := newPartitionTestCatalog(t)
	execPartitionSQL(t, c, `CREATE TABLE sales (
		id INT,
		amt INT
	) PARTITION BY RANGE (id) (
		PARTITION p0 VALUES LESS THAN (10),
		PARTITION p1 VALUES LESS THAN (20),
		PARTITION p2 VALUES LESS THAN (30),
		PARTITION p3 VALUES LESS THAN MAXVALUE
	)`)

	execPartitionSQL(t, c, `INSERT INTO sales VALUES (NULL, 1), (5, 10), (10, 20), (15, 30), (20, 40), (25, 50), (35, 60)`)

	// Exact pruning matrix
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = 15", nil, []string{"p1"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE 15 = id", nil, []string{"p1"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id < 10", nil, []string{"p0"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id <= 10", nil, []string{"p0", "p1"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id >= 10 AND id < 20", nil, []string{"p1"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id BETWEEN 10 AND 19", nil, []string{"p1"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id > 25", nil, []string{"p2", "p3"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id >= 30", nil, []string{"p3"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id IN (5, 25)", nil, []string{"p0", "p2"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = 5 OR id = 25", nil, []string{"p0", "p2"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = 5 OR amt = 60", nil, []string{"p0", "p1", "p2", "p3"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id IS NULL", nil, []string{"p0"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id <=> NULL", nil, []string{"p0"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = NULL", nil, []string{})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = ?", []interface{}{int64(25)}, []string{"p2"})
	assertPrunedParts(t, c, "SELECT * FROM sales WHERE id = ?", nil, []string{"p0", "p1", "p2", "p3"})
	assertPrunedParts(t, c, "SELECT * FROM sales s WHERE s.id = 10", nil, []string{"p1"})

	// Verify actual query results & PartitionPrunes counter increment
	before := c.PartitionPrunes()
	rows := queryPartitionSQL(t, c, "SELECT id, amt FROM sales WHERE id BETWEEN 10 AND 19 ORDER BY id")
	if len(rows) != 2 {
		t.Fatalf("BETWEEN 10 AND 19 returned %d rows, want 2: %v", len(rows), rows)
	}
	if c.PartitionPrunes() <= before {
		t.Fatalf("expected PartitionPrunes to increment, before=%d after=%d", before, c.PartitionPrunes())
	}

	// Verify NULL query returns the NULL row stored in p0
	nullRows := queryPartitionSQL(t, c, "SELECT amt FROM sales WHERE id IS NULL")
	if len(nullRows) != 1 || nullRows[0][0] != int64(1) {
		t.Fatalf("IS NULL returned %v, want [[1]]", nullRows)
	}

	// Verify UPDATE & DELETE with partition pruning work accurately
	beforeDML := c.PartitionPrunes()
	execPartitionSQL(t, c, "UPDATE sales SET amt = 300 WHERE id = 15")
	execPartitionSQL(t, c, "DELETE FROM sales WHERE id = 25")
	if c.PartitionPrunes() < beforeDML+2 {
		t.Fatalf("expected UPDATE and DELETE to prune partitions: before=%d after=%d", beforeDML, c.PartitionPrunes())
	}
	checkRows := queryPartitionSQL(t, c, "SELECT amt FROM sales WHERE id = 15")
	if len(checkRows) != 1 || checkRows[0][0] != int64(300) {
		t.Fatalf("post-UPDATE id=15 got %v, want [[300]]", checkRows)
	}
	delRows := queryPartitionSQL(t, c, "SELECT amt FROM sales WHERE id = 25")
	if len(delRows) != 0 {
		t.Fatalf("post-DELETE id=25 got %v, want empty", delRows)
	}
}

func TestPartitionPruningRangeColumnsStringAndListHash(t *testing.T) {
	c := newPartitionTestCatalog(t)

	// RANGE COLUMNS (string/date bounds)
	execPartitionSQL(t, c, `CREATE TABLE logs (
		dt VARCHAR(20) COLLATE utf8mb4_bin,
		msg VARCHAR(32)
	) PARTITION BY RANGE COLUMNS (dt) (
		PARTITION p2024 VALUES LESS THAN ('2025-01-01'),
		PARTITION p2025 VALUES LESS THAN ('2026-01-01'),
		PARTITION pmax VALUES LESS THAN MAXVALUE
	)`)
	execPartitionSQL(t, c, `INSERT INTO logs VALUES ('2024-06-01', 'a'), ('2025-07-01', 'b'), ('2026-02-01', 'c')`)
	assertPrunedParts(t, c, "SELECT * FROM logs WHERE dt >= '2025-01-01' AND dt < '2026-01-01'", nil, []string{"p2025"})
	rows := queryPartitionSQL(t, c, "SELECT msg FROM logs WHERE dt >= '2025-01-01' AND dt < '2026-01-01'")
	if len(rows) != 1 || fmt.Sprint(rows[0][0]) != "b" {
		t.Fatalf("RANGE COLUMNS query = %v (%T), want [[b]]", rows, rows[0][0])
	}

	// LIST partitions including NULL
	execPartitionSQL(t, c, `CREATE TABLE regions (
		code INT,
		name VARCHAR(20)
	) PARTITION BY LIST (code) (
		PARTITION p_east VALUES IN (1, 2),
		PARTITION p_west VALUES IN (3, 4),
		PARTITION p_null VALUES IN (NULL)
	)`)
	execPartitionSQL(t, c, `INSERT INTO regions VALUES (1, 'ny'), (3, 'sf'), (NULL, 'unknown')`)
	assertPrunedParts(t, c, "SELECT * FROM regions WHERE code = 3", nil, []string{"p_west"})
	assertPrunedParts(t, c, "SELECT * FROM regions WHERE code IN (1, 3)", nil, []string{"p_east", "p_west"})
	assertPrunedParts(t, c, "SELECT * FROM regions WHERE code IS NULL", nil, []string{"p_null"})
	assertPrunedParts(t, c, "SELECT * FROM regions WHERE code = 99", nil, []string{})
	emptyRows := queryPartitionSQL(t, c, "SELECT name FROM regions WHERE code = 99")
	if len(emptyRows) != 0 {
		t.Fatalf("unlisted LIST value returned %v, want empty", emptyRows)
	}

	// HASH partitions
	execPartitionSQL(t, c, `CREATE TABLE hashed (
		id INT,
		v INT
	) PARTITION BY HASH (id) PARTITIONS 4`)
	execPartitionSQL(t, c, `INSERT INTO hashed VALUES (0, 10), (1, 20), (2, 30), (3, 40), (4, 50)`)
	assertPrunedParts(t, c, "SELECT * FROM hashed WHERE id = 4", nil, []string{"p0"})
	assertPrunedParts(t, c, "SELECT * FROM hashed WHERE id IN (0, 4)", nil, []string{"p0"})
	assertPrunedParts(t, c, "SELECT * FROM hashed WHERE id > 1", nil, []string{"p0", "p1", "p2", "p3"})
	hRows := queryPartitionSQL(t, c, "SELECT v FROM hashed WHERE id = 4")
	if len(hRows) != 1 || hRows[0][0] != int64(50) {
		t.Fatalf("HASH pruned query = %v, want [[50]]", hRows)
	}
}

func TestPartitionPruningMonotonicExpressions(t *testing.T) {
	c := newPartitionTestCatalog(t)

	// 1. RANGE (YEAR(created))
	execPartitionSQL(t, c, `CREATE TABLE yearly_events (
		id INT,
		created DATE
	) PARTITION BY RANGE (YEAR(created)) (
		PARTITION p2023 VALUES LESS THAN (2024),
		PARTITION p2024 VALUES LESS THAN (2025),
		PARTITION p2025 VALUES LESS THAN (2026),
		PARTITION pmax VALUES LESS THAN MAXVALUE
	)`)
	execPartitionSQL(t, c, `INSERT INTO yearly_events VALUES
		(1, NULL),
		(2, '2023-05-10'),
		(3, '2024-01-01'),
		(4, '2024-12-31'),
		(5, '2025-07-04'),
		(6, '2026-02-01')`)

	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created = '2024-06-15'", nil, []string{"p2024"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created BETWEEN '2024-01-01' AND '2024-12-31'", nil, []string{"p2024"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created >= '2025-01-01'", nil, []string{"p2025", "pmax"})
	// Non-strict monotonicity: created < '2024-06-01' keeps p2023 AND p2024 (2024-01-01 < 2024-06-01 is in p2024!).
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created < '2024-06-01'", nil, []string{"p2023", "p2024"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created IS NULL", nil, []string{"p2023"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE created IN ('2023-05-10', '2025-07-04')", nil, []string{"p2023", "p2025"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE YEAR(created) = 2024", nil, []string{"p2024"})
	assertPrunedParts(t, c, "SELECT * FROM yearly_events WHERE YEAR(created) >= 2026", nil, []string{"pmax"})

	before := c.PartitionPrunes()
	rows := queryPartitionSQL(t, c, "SELECT id FROM yearly_events WHERE created BETWEEN '2024-01-01' AND '2024-12-31' ORDER BY id")
	if c.PartitionPrunes() <= before {
		t.Fatalf("expected PartitionPrunes to increment for YEAR(created)")
	}
	if len(rows) != 2 || rows[0][0] != int64(3) || rows[1][0] != int64(4) {
		t.Fatalf("YEAR(created) pruned BETWEEN = %v, want [[3] [4]]", rows)
	}

	// Verify non-strict boundary does NOT miss 2024-01-01.
	ltRows := queryPartitionSQL(t, c, "SELECT id FROM yearly_events WHERE created < '2024-06-01' ORDER BY id")
	if len(ltRows) != 2 || ltRows[0][0] != int64(2) || ltRows[1][0] != int64(3) {
		t.Fatalf("YEAR(created) < '2024-06-01' = %v, want [[2] [3]]", ltRows)
	}
}
