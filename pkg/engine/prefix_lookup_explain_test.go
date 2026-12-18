package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrefixKeyedIndexExplainAndReopen(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "prefix_lookup.db")

	db, err := Open(dbPath, EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	sess := NewSession()
	sess.SetMySQLExplain(true)
	mctx := WithSession(ctx, sess)

	if _, err := db.Exec(mctx, `CREATE TABLE docs (
		id INT PRIMARY KEY,
		slug VARCHAR(40) COLLATE utf8mb4_bin,
		UNIQUE KEY u_slug (slug(4))
	)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(mctx, `INSERT INTO docs VALUES (1, 'alpha-one'), (2, 'bravo-two')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Verify EXPLAIN shows type=ref, key=u_slug, Extra=Using where (NOT const, NOT Using index).
	rows, err := db.Query(mctx, `EXPLAIN SELECT id, slug FROM docs WHERE slug = 'alpha-one'`)
	if err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row")
	}
	vals := make([]interface{}, 12)
	ptrs := make([]interface{}, 12)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatalf("Scan EXPLAIN: %v", err)
	}
	rows.Close()

	typ, _ := vals[4].(string)
	key, _ := vals[6].(string)
	extra, _ := vals[11].(string)
	if typ != "ref" || key != "u_slug" || !strings.Contains(extra, "Using where") || strings.Contains(extra, "Using index") {
		t.Fatalf("prefix EXPLAIN = (type=%q key=%q extra=%q), want (ref, u_slug, Using where without Using index)", typ, key, extra)
	}

	// Verify EXPLAIN UPDATE and EXPLAIN DELETE also pick up the prefix-keyed index with Using where.
	for _, sql := range []string{
		`EXPLAIN UPDATE docs SET id = 10 WHERE slug = 'alpha-one'`,
		`EXPLAIN DELETE FROM docs WHERE slug = 'alpha-one'`,
	} {
		er, err := db.Query(mctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if !er.Next() {
			t.Fatalf("%s: expected row", sql)
		}
		if err := er.Scan(ptrs...); err != nil {
			t.Fatalf("%s scan: %v", sql, err)
		}
		er.Close()
		ekey, _ := vals[6].(string)
		eextra, _ := vals[11].(string)
		if ekey != "u_slug" || !strings.Contains(eextra, "Using where") {
			t.Fatalf("%s = (key=%q extra=%q), want (u_slug, Using where)", sql, ekey, eextra)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk and verify prefix lookup + recheck still work accurately.
	db2, err := Open(dbPath, EmbeddedOptions())
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	var gotID int64
	if err := db2.QueryRow(ctx, `SELECT id FROM docs WHERE slug = 'alpha-one'`).Scan(&gotID); err != nil || gotID != 1 {
		t.Fatalf("reopened match = (%d, %v), want (1, nil)", gotID, err)
	}
	var cnt int64
	if err := db2.QueryRow(ctx, `SELECT COUNT(*) FROM docs WHERE slug = 'alpha-other'`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("reopened mismatch COUNT = (%d, %v), want (0, nil)", cnt, err)
	}
}
