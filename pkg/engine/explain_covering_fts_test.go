package engine

import (
	"context"
	"strings"
	"testing"
)

func TestExplainCoveringIndexAndFullTextPlans(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	for _, ddl := range []string{
		`CREATE TABLE invoices (id INT PRIMARY KEY, company_id INT NOT NULL, amount INT NOT NULL, notes TEXT)`,
		`CREATE INDEX idx_comp_amt ON invoices (company_id, amount)`,
		`INSERT INTO invoices VALUES (1, 10, 100, 'a'), (2, 10, 200, 'b'), (3, 20, 300, 'c')`,
		`CREATE TABLE articles (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, FULLTEXT INDEX ft_art (title, body))`,
		`INSERT INTO articles VALUES (1, 'CobaltDB', 'fast embedded database'), (2, 'MySQL', 'wire protocol')`,
	} {
		if _, err := db.Exec(ctx, ddl); err != nil {
			t.Fatalf("exec %q: %v", ddl, err)
		}
	}

	// 1. Embedded EXPLAIN (traditional CobaltDB tree plan).
	checkEmbedded := func(sql, wantSub string) {
		t.Helper()
		rows, err := db.Query(ctx, "EXPLAIN "+sql)
		if err != nil {
			t.Fatalf("embedded EXPLAIN %q: %v", sql, err)
		}
		defer rows.Close()
		var buf strings.Builder
		for rows.Next() {
			var id, parent, n int64
			var op, detail, cost string
			if err := rows.Scan(&id, &parent, &op, &detail, &cost, &n); err != nil {
				t.Fatalf("scan: %v", err)
			}
			buf.WriteString(op)
			buf.WriteByte('[')
			buf.WriteString(detail)
			buf.WriteString("]\n")
		}
		if !strings.Contains(buf.String(), wantSub) {
			t.Fatalf("embedded EXPLAIN %q =\n%s\nwant substring %q", sql, buf.String(), wantSub)
		}
	}
	checkEmbedded(`SELECT id, amount FROM invoices WHERE company_id = 10`, `Index Scan[invoices (index: idx_comp_amt)]`)
	checkEmbedded(`SELECT COUNT(*) FROM invoices WHERE company_id = 10 AND amount = 100`, `Index Scan[invoices (index: idx_comp_amt)]`)
	checkEmbedded(`SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`, `Full-Text Index Search`)

	// 2. MySQL EXPLAIN (traditional, FORMAT=JSON, FORMAT=TREE).
	sess := NewSession()
	sess.SetMySQLExplain(true)
	mctx := WithSession(ctx, sess)

	// Traditional EXPLAIN: covering SELECT -> Extra contains "Using index".
	rows, err := db.Query(mctx, `EXPLAIN SELECT id, amount FROM invoices WHERE company_id = 10`)
	if err != nil {
		t.Fatalf("mysql EXPLAIN covering: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row")
	}
	var id, keyLen, rowEst interface{}
	var selType, tbl, parts, typ, poss, key, ref, filt, extra interface{}
	if err := rows.Scan(&id, &selType, &tbl, &parts, &typ, &poss, &key, &keyLen, &ref, &rowEst, &filt, &extra); err != nil {
		t.Fatalf("scan traditional EXPLAIN: %v", err)
	}
	rows.Close()
	if key != "idx_comp_amt" || extra == nil || !strings.Contains(extra.(string), "Using index") {
		t.Fatalf("covering traditional EXPLAIN: type=%v key=%v extra=%v", typ, key, extra)
	}

	// Traditional EXPLAIN: non-covering SELECT * -> Extra must NOT contain "Using index".
	rows, err = db.Query(mctx, `EXPLAIN SELECT * FROM invoices WHERE company_id = 10`)
	if err != nil {
		t.Fatalf("mysql EXPLAIN non-covering: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row")
	}
	if err := rows.Scan(&id, &selType, &tbl, &parts, &typ, &poss, &key, &keyLen, &ref, &rowEst, &filt, &extra); err != nil {
		t.Fatalf("scan non-covering EXPLAIN: %v", err)
	}
	rows.Close()
	if extra != nil && strings.Contains(extra.(string), "Using index") {
		t.Fatalf("non-covering SELECT * falsely reported Using index: extra=%v", extra)
	}

	// Traditional EXPLAIN: FULLTEXT search -> type="fulltext", key="ft_art".
	rows, err = db.Query(mctx, `EXPLAIN SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`)
	if err != nil {
		t.Fatalf("mysql EXPLAIN fulltext: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row")
	}
	if err := rows.Scan(&id, &selType, &tbl, &parts, &typ, &poss, &key, &keyLen, &ref, &rowEst, &filt, &extra); err != nil {
		t.Fatalf("scan fulltext EXPLAIN: %v", err)
	}
	rows.Close()
	if typ != "fulltext" || key != "ft_art" {
		t.Fatalf("fulltext traditional EXPLAIN: type=%v key=%v extra=%v, want fulltext/ft_art", typ, key, extra)
	}

	// FORMAT=JSON: covering -> "using_index": true; fulltext -> "access_type": "fulltext".
	var jsonPlan string
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT id, amount FROM invoices WHERE company_id = 10`).Scan(&jsonPlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=JSON covering: %v", err)
	}
	if !strings.Contains(jsonPlan, `"using_index": true`) {
		t.Fatalf("FORMAT=JSON covering missing using_index: %s", jsonPlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`).Scan(&jsonPlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=JSON fulltext: %v", err)
	}
	if !strings.Contains(jsonPlan, `"access_type": "fulltext"`) {
		t.Fatalf("FORMAT=JSON fulltext missing access_type fulltext: %s", jsonPlan)
	}

	// FORMAT=TREE: covering -> "Covering index lookup"; fulltext -> "Full-text index search".
	var treePlan string
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=TREE SELECT id, amount FROM invoices WHERE company_id = 10`).Scan(&treePlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=TREE covering: %v", err)
	}
	if !strings.Contains(treePlan, `Covering index lookup on invoices using idx_comp_amt`) {
		t.Fatalf("FORMAT=TREE covering = %s", treePlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=TREE SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`).Scan(&treePlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=TREE fulltext: %v", err)
	}
	if !strings.Contains(treePlan, `Full-text index search on articles using ft_art`) {
		t.Fatalf("FORMAT=TREE fulltext = %s", treePlan)
	}

	// 3. Covering ordered LIMIT scan (no WHERE): type="index", Extra="Using index" (no filesort!).
	for _, ddl := range []string{
		`CREATE TABLE feed (id INT PRIMARY KEY, created_at DATETIME NOT NULL, body TEXT)`,
		`CREATE INDEX idx_feed_created ON feed (created_at)`,
		`INSERT INTO feed VALUES (1, '2026-01-01 00:00:00', 'a'), (2, '2026-01-02 00:00:00', 'b'), (3, '2026-01-03 00:00:00', 'c')`,
	} {
		if _, err := db.Exec(ctx, ddl); err != nil {
			t.Fatalf("exec %q: %v", ddl, err)
		}
	}
	rows, err = db.Query(mctx, `EXPLAIN SELECT id, created_at FROM feed ORDER BY created_at DESC LIMIT 2`)
	if err != nil {
		t.Fatalf("EXPLAIN covering ordered LIMIT: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row for ordered LIMIT")
	}
	if err := rows.Scan(&id, &selType, &tbl, &parts, &typ, &poss, &key, &keyLen, &ref, &rowEst, &filt, &extra); err != nil {
		t.Fatalf("scan ordered LIMIT EXPLAIN: %v", err)
	}
	rows.Close()
	if typ != "index" || key != "idx_feed_created" || extra == nil || !strings.Contains(extra.(string), "Using index") || strings.Contains(extra.(string), "Using filesort") {
		t.Fatalf("covering ordered LIMIT EXPLAIN: type=%v key=%v extra=%v, want type=index key=idx_feed_created extra=Using index (no filesort)", typ, key, extra)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=TREE SELECT id, created_at FROM feed ORDER BY created_at DESC LIMIT 2`).Scan(&treePlan); err != nil {
		t.Fatalf("FORMAT=TREE ordered LIMIT: %v", err)
	}
	if !strings.Contains(treePlan, `Covering index scan on feed using idx_feed_created`) {
		t.Fatalf("FORMAT=TREE ordered LIMIT = %s", treePlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT SUM(amount), AVG(amount) FROM invoices WHERE company_id = 10`).Scan(&jsonPlan); err != nil {
		t.Fatalf("FORMAT=JSON covering aggregate: %v", err)
	}
	if !strings.Contains(jsonPlan, `"using_index": true`) {
		t.Fatalf("FORMAT=JSON covering aggregate missing using_index: %s", jsonPlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT amount, COUNT(*) FROM invoices WHERE company_id = 10 GROUP BY amount`).Scan(&jsonPlan); err != nil {
		t.Fatalf("FORMAT=JSON covering GROUP BY: %v", err)
	}
	if !strings.Contains(jsonPlan, `"using_index": true`) {
		t.Fatalf("FORMAT=JSON covering GROUP BY missing using_index: %s", jsonPlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb') > 0`).Scan(&jsonPlan); err != nil {
		t.Fatalf("FORMAT=JSON fulltext score comparison: %v", err)
	}
	if !strings.Contains(jsonPlan, `"access_type": "fulltext"`) {
		t.Fatalf("FORMAT=JSON fulltext score comparison missing access_type fulltext: %s", jsonPlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT id, amount FROM invoices WHERE company_id IN (10, 20)`).Scan(&jsonPlan); err != nil {
		t.Fatalf("FORMAT=JSON covering IN-list: %v", err)
	}
	if !strings.Contains(jsonPlan, `"using_index": true`) {
		t.Fatalf("FORMAT=JSON covering IN-list missing using_index: %s", jsonPlan)
	}

	// 4. SHOW STATUS exposes Select_covering_index and Select_fulltext_prune live.
	if _, err := db.Query(ctx, `SELECT id, amount FROM invoices WHERE company_id = 10`); err != nil {
		t.Fatalf("covering query: %v", err)
	}
	if _, err := db.Query(ctx, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`); err != nil {
		t.Fatalf("fts query: %v", err)
	}
	var varName string
	var covVal, ftsVal int64
	if err := db.QueryRow(ctx, `SHOW STATUS LIKE 'Select_covering_index'`).Scan(&varName, &covVal); err != nil {
		t.Fatalf("SHOW STATUS Select_covering_index: %v", err)
	}
	if covVal < 1 {
		t.Fatalf("Select_covering_index = %d, want >= 1", covVal)
	}
	if err := db.QueryRow(ctx, `SHOW STATUS LIKE 'Select_fulltext_prune'`).Scan(&varName, &ftsVal); err != nil {
		t.Fatalf("SHOW STATUS Select_fulltext_prune: %v", err)
	}
	if ftsVal < 1 {
		t.Fatalf("Select_fulltext_prune = %d, want >= 1", ftsVal)
	}

	// 5. EXPLAIN ANALYZE runs the SELECT and reports real timing + actual row count
	// (works for both embedded sessions and MySQL sessions).
	var analyzePlan string
	if err := db.QueryRow(ctx, `EXPLAIN ANALYZE SELECT id, amount FROM invoices WHERE company_id = 10`).Scan(&analyzePlan); err != nil {
		t.Fatalf("embedded EXPLAIN ANALYZE: %v", err)
	}
	if !strings.Contains(analyzePlan, `Covering index lookup on invoices using idx_comp_amt`) ||
		!strings.Contains(analyzePlan, `(actual time=`) ||
		!strings.Contains(analyzePlan, `rows=2 loops=1)`) {
		t.Fatalf("embedded EXPLAIN ANALYZE unexpected output:\n%s", analyzePlan)
	}
	if err := db.QueryRow(mctx, `EXPLAIN ANALYZE SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`).Scan(&analyzePlan); err != nil {
		t.Fatalf("mysql EXPLAIN ANALYZE fulltext: %v", err)
	}
	if !strings.Contains(analyzePlan, `Full-text index search on articles using ft_art`) ||
		!strings.Contains(analyzePlan, `rows=1 loops=1)`) {
		t.Fatalf("mysql EXPLAIN ANALYZE fulltext unexpected output:\n%s", analyzePlan)
	}
}
