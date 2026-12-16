package catalog

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func parseCoveringSelect(t *testing.T, sql string) *query.SelectStmt {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	sel, ok := stmt.(*query.SelectStmt)
	if !ok {
		t.Fatalf("expected SelectStmt for %q, got %T", sql, stmt)
	}
	return sel
}

func mustExecCatalogSQL(t *testing.T, cat *Catalog, sql string) {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	ctx := context.Background()
	switch s := stmt.(type) {
	case *query.CreateTableStmt:
		if err := cat.CreateTable(s); err != nil {
			t.Fatalf("CreateTable %q: %v", sql, err)
		}
	case *query.CreateIndexStmt:
		if err := cat.CreateIndex(s); err != nil {
			t.Fatalf("CreateIndex %q: %v", sql, err)
		}
	case *query.InsertStmt:
		if _, _, err := cat.Insert(ctx, s, nil); err != nil {
			t.Fatalf("Insert %q: %v", sql, err)
		}
	case *query.DeleteStmt:
		if _, _, err := cat.Delete(ctx, s, nil); err != nil {
			t.Fatalf("Delete %q: %v", sql, err)
		}
	default:
		t.Fatalf("unsupported stmt %T for %q", stmt, sql)
	}
}

func newCoveringTestCatalog(t *testing.T) *Catalog {
	t.Helper()
	be := storage.NewMemory()
	pool := storage.NewBufferPool(1024, be)
	t.Cleanup(func() { _ = pool.Close() })
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	return New(tree, pool, nil)
}

func TestCoveringIndexScanAndCompositeCount(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE invoices (
		id INT PRIMARY KEY,
		company_id INT NOT NULL,
		status VARCHAR(32) COLLATE utf8mb4_0900_ai_ci NOT NULL,
		amount INT NOT NULL,
		created_at DATETIME NOT NULL,
		notes TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_company_status_amount ON invoices (company_id, status, amount, created_at)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO invoices VALUES
		(1, 10, 'Paid', 100, '2026-01-01 10:00:00', 'n1'),
		(2, 10, 'paid', 300, '2026-01-02 10:00:00', 'n2'),
		(3, 10, 'open', 200, '2026-01-03 10:00:00', 'n3'),
		(4, 20, 'paid', 500, '2026-01-04 10:00:00', 'n4')`)

	// 1. Composite COUNT(*) and COUNT(1) answered purely from index.
	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT COUNT(*) FROM invoices WHERE company_id = 10 AND status = 'PAID'`), nil)
	if err != nil {
		t.Fatalf("composite COUNT(*): %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("composite COUNT(*) = %v, want [[2]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected composite COUNT(*) to increment CoveringIndexScans (before=%d after=%d)", before, cat.CoveringIndexScans())
	}

	before = cat.CoveringIndexScans()
	cols, rows, err := cat.Select(parseCoveringSelect(t, `SELECT COUNT(1) FROM invoices WHERE company_id = 10 AND status = 'paid'`), nil)
	if err != nil {
		t.Fatalf("composite COUNT(1): %v", err)
	}
	if len(cols) != 1 || cols[0] != "COUNT(1)" || len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("composite COUNT(1) = cols:%v rows:%v, want [COUNT(1)] [[2]]", cols, rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected composite COUNT(1) to increment CoveringIndexScans")
	}

	// 2. Covering index SELECT projecting PK + non-folded index columns (INT + DATETIME),
	// while filtering on folded VARCHAR column (status) ONLY in WHERE.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, amount, created_at FROM invoices WHERE company_id = 10 AND status = 'paid' ORDER BY amount DESC`), nil)
	if err != nil {
		t.Fatalf("covering SELECT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(2) || rows[0][1] != int64(300) || rows[0][2] != "2026-01-02 10:00:00" ||
		rows[1][0] != int64(1) || rows[1][1] != int64(100) {
		t.Fatalf("covering SELECT rows = %v, want [[2 300 2026-01-02 10:00:00] [1 100 2026-01-01 10:00:00]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering SELECT to increment CoveringIndexScans")
	}

	// 3. Residual predicate on covered column (amount > 150) with folded prefix column.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, amount FROM invoices WHERE company_id = 10 AND status = 'paid' AND amount > 150`), nil)
	if err != nil {
		t.Fatalf("covering residual SELECT: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(2) || rows[0][1] != int64(300) {
		t.Fatalf("covering residual SELECT = %v, want [[2 300]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering residual SELECT to increment CoveringIndexScans")
	}

	// 4. Folded column projected in SELECT must fall back to table scan to preserve original casing ('Paid').
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, status FROM invoices WHERE company_id = 10 AND status = 'paid' ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("folded projection SELECT: %v", err)
	}
	if len(rows) != 2 || rows[0][1] != "Paid" || rows[1][1] != "paid" {
		t.Fatalf("folded projection lost original casing: %v", rows)
	}
	if cat.CoveringIndexScans() != before {
		t.Fatalf("folded text projection should NOT use covering index (got %d, want %d)", cat.CoveringIndexScans(), before)
	}

	// 5. Uncovered column ('notes') falls back to normal table lookup.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, notes FROM invoices WHERE company_id = 10 AND status = 'open'`), nil)
	if err != nil {
		t.Fatalf("uncovered SELECT: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(3) || rows[0][1] != "n3" {
		t.Fatalf("uncovered SELECT = %v, want [[3 n3]]", rows)
	}
	if cat.CoveringIndexScans() != before {
		t.Fatalf("uncovered SELECT should NOT use covering index")
	}

	// 6. Conflicting duplicate predicates must return 0 rows and COUNT(*) = 0.
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT COUNT(*) FROM invoices WHERE company_id = 10 AND company_id = 20`), nil)
	if err != nil {
		t.Fatalf("conflicting COUNT(*): %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(0) {
		t.Fatalf("conflicting COUNT(*) = %v, want [[0]]", rows)
	}
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM invoices WHERE company_id = 10 AND company_id = 20`), nil)
	if err != nil {
		t.Fatalf("conflicting SELECT: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("conflicting SELECT = %v, want empty", rows)
	}

	// 7. DELETE removes index entry; covering scan immediately reflects deletion.
	mustExecCatalogSQL(t, cat, `DELETE FROM invoices WHERE id = 2`)
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM invoices WHERE company_id = 10 AND status = 'paid'`), nil)
	if err != nil {
		t.Fatalf("covering after DELETE: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("covering after DELETE = %v, want [[1]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering scan after DELETE")
	}
}

func TestCoveringIndexNullableCompositeSafety(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	// UNIQUE composite index does NOT store NULL entries (NullEntries=false).
	mustExecCatalogSQL(t, cat, `CREATE TABLE items (
		id INT PRIMARY KEY,
		tenant_id INT NOT NULL,
		code INT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE UNIQUE INDEX uq_tenant_code ON items (tenant_id, code)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO items VALUES (1, 7, 100), (2, 7, NULL)`)

	// Querying only leading column tenant_id = 7 MUST NOT omit row (2, 7, NULL)!
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT COUNT(*) FROM items WHERE tenant_id = 7`), nil)
	if err != nil {
		t.Fatalf("nullable composite COUNT(*): %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("nullable composite COUNT(*) = %v, want [[2]]", rows)
	}
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM items WHERE tenant_id = 7 ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("nullable composite SELECT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(1) || rows[1][0] != int64(2) {
		t.Fatalf("nullable composite SELECT = %v, want [[1] [2]]", rows)
	}
}

func TestCoveringIndexNonUniqueNullEntriesAndTxnPendingWrites(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE events (
		id INT PRIMARY KEY,
		tenant_id INT NOT NULL,
		score INT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_tenant_score ON events (tenant_id, score)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO events VALUES (1, 5, 42), (2, 5, NULL), (3, 5, 99)`)

	// Non-unique composite index stores NULL entries -> covering scan handles NULLs accurately.
	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id, score FROM events WHERE tenant_id = 5 ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("non-unique nullable covering SELECT: %v", err)
	}
	if len(rows) != 3 || rows[0][1] != int64(42) || rows[1][1] != nil || rows[2][1] != int64(99) {
		t.Fatalf("non-unique nullable covering SELECT = %v, want [[1 42] [2 <nil>] [3 99]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected non-unique composite covering scan to fire")
	}

	// Read-your-writes inside an uncommitted transaction must NOT miss pending writes.
	cat.BeginTransaction(101)
	mustExecCatalogSQL(t, cat, `INSERT INTO events VALUES (4, 5, 77)`)
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, score FROM events WHERE tenant_id = 5 ORDER BY id ASC`), nil)
	if err != nil {
		cat.RollbackTransaction()
		t.Fatalf("pending-write SELECT: %v", err)
	}
	if len(rows) != 4 || rows[3][0] != int64(4) || rows[3][1] != int64(77) {
		cat.RollbackTransaction()
		t.Fatalf("pending-write SELECT missed uncommitted row: %v", rows)
	}
	cat.RollbackTransaction()
}

type noReadTableStore struct {
	btree.TreeStore
	t *testing.T
}

func (n *noReadTableStore) Get(key []byte) ([]byte, error) {
	n.t.Helper()
	n.t.Fatalf("unexpected primary table Get(%q) during covering index scan", string(key))
	return nil, nil
}

func (n *noReadTableStore) Scan(startKey, endKey []byte) (btree.TreeIterator, error) {
	n.t.Helper()
	n.t.Fatalf("unexpected primary table Scan(%q, %q) during covering index scan", string(startKey), string(endKey))
	return nil, nil
}

func TestCoveringIndexZeroPrimaryTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE orders (
		id INT PRIMARY KEY,
		customer_id INT NOT NULL,
		total INT NOT NULL,
		payload TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_cust_total ON orders (customer_id, total)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO orders VALUES
		(10, 1, 50, 'big-json-1'),
		(20, 1, 150, 'big-json-2'),
		(30, 2, 250, 'big-json-3')`)

	orig := cat.tableTrees["orders"]
	cat.tableTrees["orders"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["orders"] = orig }()

	// Both covering SELECT and composite COUNT(*) MUST succeed with 0 calls to primary table Get/Scan!
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id, total FROM orders WHERE customer_id = 1 ORDER BY total DESC`), nil)
	if err != nil {
		t.Fatalf("zero-read covering SELECT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(20) || rows[0][1] != int64(150) || rows[1][0] != int64(10) || rows[1][1] != int64(50) {
		t.Fatalf("zero-read covering SELECT = %v, want [[20 150] [10 50]]", rows)
	}

	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT COUNT(*) FROM orders WHERE customer_id = 1 AND total = 150`), nil)
	if err != nil {
		t.Fatalf("zero-read composite COUNT(*): %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("zero-read composite COUNT(*) = %v, want [[1]]", rows)
	}
}

func TestCoveringIndexMinMaxAndRangeLikeZeroTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE logs (
		id INT PRIMARY KEY,
		created_at DATETIME,
		sku VARCHAR(64) COLLATE utf8mb4_bin,
		detail TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_logs_created ON logs (created_at)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_logs_sku ON logs (sku)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO logs VALUES
		(1, '2026-01-15 08:00:00', 'SKU-A01', 'd1'),
		(2, '2026-02-10 12:00:00', 'SKU-B01', 'd2'),
		(3, '2026-02-25 18:30:00', 'SKU-B02', 'd3'),
		(4, '2026-03-05 09:15:00', 'SKU-C01', 'd4'),
		(5, NULL, NULL, 'd5')`)

	orig := cat.tableTrees["logs"]
	cat.tableTrees["logs"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["logs"] = orig }()

	// 1. O(log N) MIN/MAX on secondary DATETIME index with ZERO primary table reads.
	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT MIN(created_at), MAX(created_at) FROM logs`), nil)
	if err != nil {
		t.Fatalf("covering MIN/MAX: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != "2026-01-15 08:00:00" || rows[0][1] != "2026-03-05 09:15:00" {
		t.Fatalf("covering MIN/MAX = %v, want [[2026-01-15 08:00:00 2026-03-05 09:15:00]]", rows)
	}
	if cat.CoveringIndexScans() < before+2 {
		t.Fatalf("expected covering MIN/MAX to increment CoveringIndexScans")
	}

	// 2. Covering DATETIME range scan with ZERO primary table reads.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, created_at FROM logs WHERE created_at >= '2026-02-01 00:00:00' AND created_at < '2026-03-01 00:00:00' ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("covering DATETIME range: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(2) || rows[1][0] != int64(3) {
		t.Fatalf("covering DATETIME range = %v, want ids 2, 3", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering DATETIME range to increment CoveringIndexScans")
	}

	// 3. Covering LIKE 'prefix%' scan on binary-collated VARCHAR index with ZERO primary table reads.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, sku FROM logs WHERE sku LIKE 'SKU-B%' ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("covering LIKE prefix: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(2) || rows[0][1] != "SKU-B01" || rows[1][0] != int64(3) || rows[1][1] != "SKU-B02" {
		t.Fatalf("covering LIKE prefix = %v, want [[2 SKU-B01] [3 SKU-B02]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering LIKE prefix to increment CoveringIndexScans")
	}
}

func TestCoveringOrderedIndexLimitZeroTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE feed (
		id INT PRIMARY KEY,
		tenant_id INT NOT NULL,
		created_at DATETIME NOT NULL,
		body TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_feed_created ON feed (created_at)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_feed_tenant_created ON feed (tenant_id, created_at)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO feed VALUES
		(1, 1, '2026-01-01 00:00:00', 'b1'),
		(2, 1, '2026-01-03 00:00:00', 'b2'),
		(3, 1, '2026-01-02 00:00:00', 'b3'),
		(4, 1, '2026-01-04 00:00:00', 'b4'),
		(5, 2, '2026-01-05 00:00:00', 'b5')`)

	orig := cat.tableTrees["feed"]
	cat.tableTrees["feed"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["feed"] = orig }()

	// 1. Single-column ORDER BY created_at DESC LIMIT 2 OFFSET 1 with ZERO primary table reads.
	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id, created_at FROM feed ORDER BY created_at DESC LIMIT 2 OFFSET 1`), nil)
	if err != nil {
		t.Fatalf("single-col ordered covering LIMIT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(4) || rows[1][0] != int64(2) {
		t.Fatalf("single-col ordered covering LIMIT = %v, want ids [4, 2]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected single-col ordered covering scan to increment CoveringIndexScans")
	}

	// 2. Composite WHERE tenant_id = 1 ORDER BY created_at DESC LIMIT 2 with ZERO primary table reads.
	before = cat.CoveringIndexScans()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id, created_at FROM feed WHERE tenant_id = 1 ORDER BY created_at DESC LIMIT 2`), nil)
	if err != nil {
		t.Fatalf("composite ordered covering LIMIT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(4) || rows[1][0] != int64(2) {
		t.Fatalf("composite ordered covering LIMIT = %v, want ids [4, 2]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected composite ordered covering scan to increment CoveringIndexScans")
	}
}

func TestCoveringIndexSimpleAggregatesZeroTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE sales (
		id INT PRIMARY KEY,
		company_id INT NOT NULL,
		amount INT,
		notes TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_sales_comp_amt ON sales (company_id, amount)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO sales VALUES
		(1, 10, 100, 'a'),
		(2, 10, 250, 'b'),
		(3, 10, NULL, 'c'),
		(4, 10, 50, 'd'),
		(5, 20, 999, 'e')`)

	orig := cat.tableTrees["sales"]
	cat.tableTrees["sales"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["sales"] = orig }()

	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT SUM(amount), MIN(amount), MAX(amount), COUNT(amount), COUNT(*) FROM sales WHERE company_id = 10`), nil)
	if err != nil {
		t.Fatalf("covering aggregates: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(400) || rows[0][1] != int64(50) || rows[0][2] != int64(250) || rows[0][3] != int64(3) || rows[0][4] != int64(4) {
		t.Fatalf("covering aggregates = %v, want [[400 50 250 3 4]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering aggregates to increment CoveringIndexScans")
	}
}

func TestCoveringIndexGroupByZeroTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE ledger (
		id INT PRIMARY KEY,
		company_id INT NOT NULL,
		category_id INT NOT NULL,
		amount INT NOT NULL,
		memo TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_ledger_cov ON ledger (company_id, category_id, amount)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO ledger VALUES
		(1, 10, 1, 100, 'm1'),
		(2, 10, 1, 250, 'm2'),
		(3, 10, 2, 50, 'm3'),
		(4, 20, 1, 999, 'm4')`)

	orig := cat.tableTrees["ledger"]
	cat.tableTrees["ledger"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["ledger"] = orig }()

	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT category_id, COUNT(*) AS cnt, SUM(amount) AS total FROM ledger WHERE company_id = 10 GROUP BY category_id HAVING total >= 50 ORDER BY category_id ASC`), nil)
	if err != nil {
		t.Fatalf("covering GROUP BY: %v", err)
	}
	if len(rows) != 2 ||
		rows[0][0] != int64(1) || rows[0][1] != int64(2) || rows[0][2] != int64(350) ||
		rows[1][0] != int64(2) || rows[1][1] != int64(1) || rows[1][2] != int64(50) {
		t.Fatalf("covering GROUP BY = %v, want [[1 2 350] [2 1 50]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering GROUP BY to increment CoveringIndexScans")
	}
}

func TestCoveringIndexInListZeroTableReads(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecCatalogSQL(t, cat, `CREATE TABLE shipments (
		id INT PRIMARY KEY,
		user_id INT NOT NULL,
		total INT NOT NULL,
		address TEXT
	)`)
	mustExecCatalogSQL(t, cat, `CREATE INDEX idx_ship_user_total ON shipments (user_id, total)`)
	mustExecCatalogSQL(t, cat, `INSERT INTO shipments VALUES
		(1, 10, 50, 'a1'),
		(2, 20, 120, 'a2'),
		(3, 30, 80, 'a3'),
		(4, 20, 200, 'a4')`)

	orig := cat.tableTrees["shipments"]
	cat.tableTrees["shipments"] = &noReadTableStore{TreeStore: orig, t: t}
	defer func() { cat.tableTrees["shipments"] = orig }()

	// Duplicate IN values (20, 20) + residual predicate (total >= 100) + ZERO primary table reads.
	before := cat.CoveringIndexScans()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id, user_id, total FROM shipments WHERE user_id IN (10, 20, 20, NULL) AND total >= 100 ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("covering IN-list SELECT: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(2) || rows[0][2] != int64(120) || rows[1][0] != int64(4) || rows[1][2] != int64(200) {
		t.Fatalf("covering IN-list SELECT = %v, want [[2 20 120] [4 20 200]]", rows)
	}
	if cat.CoveringIndexScans() != before+1 {
		t.Fatalf("expected covering IN-list SELECT to increment CoveringIndexScans")
	}
}
