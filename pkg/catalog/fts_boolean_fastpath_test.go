package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestFullTextBooleanWhereSkipsRedundantIDFScan(t *testing.T) {
	bp, err := storage.NewBufferPoolWithError(64, storage.NewMemory())
	if err != nil {
		t.Fatalf("NewBufferPoolWithError: %v", err)
	}
	defer bp.Close()

	tree, err := btree.NewBTree(bp)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, bp, nil)

	createStmt, err := query.Parse("CREATE TABLE articles (id INTEGER PRIMARY KEY, body TEXT)")
	if err != nil {
		t.Fatalf("parse create: %v", err)
	}
	if err := cat.CreateTable(createStmt.(*query.CreateTableStmt)); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	if err := cat.CreateFTSIndex("ft_body", "articles", []string{"body"}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}

	for _, sql := range []string{
		"INSERT INTO articles VALUES (1, 'cobalt embedded database engine')",
		"INSERT INTO articles VALUES (2, 'mysql wire protocol server')",
		"INSERT INTO articles VALUES (3, 'cobalt mysql protocol database')",
	} {
		ins, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("parse insert: %v", err)
		}
		if _, _, err := cat.Insert(nil, ins.(*query.InsertStmt), nil); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}

	// 1. Boolean-only WHERE MATCH(...) AGAINST('cobalt') skips the redundant IDF
	// scan AND is pruned by the live FTS postings index (0 full table scans).
	boolStmt, err := query.Parse("SELECT id FROM articles WHERE MATCH(body) AGAINST('cobalt') ORDER BY id")
	if err != nil {
		t.Fatalf("parse bool match: %v", err)
	}
	scansBefore := cat.selectScans.Load()
	_, rows, err := cat.Select(boolStmt.(*query.SelectStmt), nil)
	if err != nil {
		t.Fatalf("Select bool match: %v", err)
	}
	scansAfter := cat.selectScans.Load()
	if len(rows) != 2 {
		t.Fatalf("bool match rows = %d, want 2 (%v)", len(rows), rows)
	}
	if delta := scansAfter - scansBefore; delta != 0 {
		t.Fatalf("boolean-only WHERE MATCH performed %d full scans, want 0 (IDF scan skipped + postings pruned)", delta)
	}

	// 1b. Boolean-only prefix wildcard falls back to main table scan (1 full scan),
	// still skipping the redundant IDF scan (would be 2 without the fast path).
	prefixStmt, err := query.Parse("SELECT id FROM articles WHERE MATCH(body) AGAINST('cob*' IN BOOLEAN MODE) ORDER BY id")
	if err != nil {
		t.Fatalf("parse prefix match: %v", err)
	}
	scansBefore = cat.selectScans.Load()
	_, rows, err = cat.Select(prefixStmt.(*query.SelectStmt), nil)
	if err != nil {
		t.Fatalf("Select prefix match: %v", err)
	}
	scansAfter = cat.selectScans.Load()
	if len(rows) != 2 {
		t.Fatalf("prefix match rows = %d, want 2 (%v)", len(rows), rows)
	}
	if delta := scansAfter - scansBefore; delta != 1 {
		t.Fatalf("boolean-only prefix WHERE MATCH performed %d full scans, want 1 (redundant IDF scan not skipped)", delta)
	}

	// 2. WHERE MATCH(...) > 0.01 observes the numeric score and must compute IDF relevance.
	scoreWhereStmt, err := query.Parse("SELECT id FROM articles WHERE MATCH(body) AGAINST('cobalt') > 0.01 ORDER BY id")
	if err != nil {
		t.Fatalf("parse score where: %v", err)
	}
	_, scoreRows, err := cat.Select(scoreWhereStmt.(*query.SelectStmt), nil)
	if err != nil {
		t.Fatalf("Select score where: %v", err)
	}
	if len(scoreRows) != 2 {
		t.Fatalf("score where rows = %d, want 2", len(scoreRows))
	}

	// 3. SELECT MATCH(...) must return positive float64 relevance scores.
	selectScoreStmt, err := query.Parse("SELECT id, MATCH(body) AGAINST('cobalt') FROM articles WHERE id = 1")
	if err != nil {
		t.Fatalf("parse select score: %v", err)
	}
	_, selRows, err := cat.Select(selectScoreStmt.(*query.SelectStmt), nil)
	if err != nil {
		t.Fatalf("Select score: %v", err)
	}
	if len(selRows) != 1 {
		t.Fatalf("select score rows = %d, want 1", len(selRows))
	}
	score, ok := selRows[0][1].(float64)
	if !ok || score <= 0 {
		t.Fatalf("expected positive float64 relevance score, got %T (%v)", selRows[0][1], selRows[0][1])
	}
}
