package catalog

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func mustExecFTSSQL(t *testing.T, cat *Catalog, sql string) {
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
	case *query.UpdateStmt:
		if _, _, err := cat.Update(ctx, s, nil); err != nil {
			t.Fatalf("Update %q: %v", sql, err)
		}
	case *query.DeleteStmt:
		if _, _, err := cat.Delete(ctx, s, nil); err != nil {
			t.Fatalf("Delete %q: %v", sql, err)
		}
	default:
		t.Fatalf("unsupported stmt %T for %q", stmt, sql)
	}
}

func TestFTSLivePostingsPruningAndDMLRefresh(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecFTSSQL(t, cat, `CREATE TABLE articles (
		id INT PRIMARY KEY,
		title VARCHAR(200),
		body TEXT
	)`)
	if err := cat.CreateFTSIndex("ft_articles", "articles", []string{"title", "body"}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}

	// Insert rows AFTER creating the FULLTEXT index (tests live invalidation/rebuild).
	mustExecFTSSQL(t, cat, `INSERT INTO articles VALUES
		(1, 'CobaltDB Storage', 'BTree and WAL durability engine'),
		(2, 'MySQL Protocol', 'Wire framing and prepared statements'),
		(3, 'CobaltDB Indexing', 'Covering index and BTree range scans'),
		(4, 'Backup Guide', 'Encrypted snapshots and point in time recovery')`)

	// 1. Natural language search pruned by live FTS postings index (0 full table scans).
	prunesBefore := cat.FTSIndexPrunes()
	scansBefore := cat.selectScans.Load()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb') ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("FTS natural select: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(1) || rows[1][0] != int64(3) {
		t.Fatalf("FTS natural select = %v, want [[1] [3]]", rows)
	}
	if cat.FTSIndexPrunes() != prunesBefore+1 {
		t.Fatalf("expected FTSIndexPrunes to increment (before=%d after=%d)", prunesBefore, cat.FTSIndexPrunes())
	}
	if cat.selectScans.Load() != scansBefore {
		t.Fatalf("expected 0 full table scans for FTS pruned query (before=%d after=%d)", scansBefore, cat.selectScans.Load())
	}

	// 2. Boolean mode +required intersection (+cobaltdb +durability -> only row 1).
	prunesBefore = cat.FTSIndexPrunes()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('+cobaltdb +durability' IN BOOLEAN MODE)`), nil)
	if err != nil {
		t.Fatalf("FTS boolean intersection: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("FTS boolean intersection = %v, want [[1]]", rows)
	}
	if cat.FTSIndexPrunes() != prunesBefore+1 {
		t.Fatalf("expected boolean intersection to use FTS postings")
	}

	// 2b. Score comparison WHERE MATCH(...) > 0 also prunes candidates via FTS postings.
	prunesBefore = cat.FTSIndexPrunes()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb') > 0 ORDER BY id ASC`), nil)
	if err != nil {
		t.Fatalf("FTS score comparison select: %v", err)
	}
	if len(rows) != 2 || rows[0][0] != int64(1) || rows[1][0] != int64(3) {
		t.Fatalf("FTS score comparison = %v, want [[1] [3]]", rows)
	}
	// The score's statistics count the word's rows through the postings
	// too (fullTextStatsByWord): two pruned reads.
	if cat.FTSIndexPrunes() != prunesBefore+2 {
		t.Fatalf("expected WHERE MATCH > 0 and its statistics to use FTS postings pruning (before=%d after=%d)", prunesBefore, cat.FTSIndexPrunes())
	}

	// 3. UPDATE changes indexed words -> postings auto-refresh on next search.
	mustExecFTSSQL(t, cat, `UPDATE articles SET body = 'Vector similarity search' WHERE id = 1`)
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('durability')`), nil)
	if err != nil {
		t.Fatalf("FTS after UPDATE (removed word): %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("stale FTS hit after UPDATE: got %v, want empty", rows)
	}
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('similarity')`), nil)
	if err != nil {
		t.Fatalf("FTS after UPDATE (added word): %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("missed updated word after UPDATE: got %v, want [[1]]", rows)
	}

	// 4. DELETE removes row -> postings auto-refresh.
	mustExecFTSSQL(t, cat, `DELETE FROM articles WHERE id = 3`)
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('cobaltdb')`), nil)
	if err != nil {
		t.Fatalf("FTS after DELETE: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("FTS after DELETE = %v, want [[1]]", rows)
	}

	// 5. Uncommitted transaction INSERT is visible (complete=false merges pending writes).
	cat.BeginTransaction(55)
	mustExecFTSSQL(t, cat, `INSERT INTO articles VALUES (5, 'Pending', 'Quantum cobaltdb transaction')`)
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('quantum')`), nil)
	if err != nil {
		cat.RollbackTransaction()
		t.Fatalf("FTS in txn: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(5) {
		cat.RollbackTransaction()
		t.Fatalf("FTS missed uncommitted row: got %v, want [[5]]", rows)
	}
	cat.RollbackTransaction()

	// After rollback, row 5 must not appear.
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM articles WHERE MATCH(title, body) AGAINST('quantum')`), nil)
	if err != nil {
		t.Fatalf("FTS after rollback: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("FTS after rollback = %v, want empty", rows)
	}
}

func TestFTSLivePostingsNgramAndSnapshotIsolation(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecFTSSQL(t, cat, `CREATE TABLE docs (id INT PRIMARY KEY, content TEXT)`)
	if err := cat.CreateFTSIndex("ft_docs_ngram", "docs", []string{"content"}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}
	cat.mu.Lock()
	cat.ftsIndexes["ft_docs_ngram"].Parser = "ngram"
	cat.mu.Unlock()

	mustExecFTSSQL(t, cat, `INSERT INTO docs VALUES (1, '数据库引擎'), (2, '网络协议')`)

	prunesBefore := cat.FTSIndexPrunes()
	_, rows, err := cat.Select(parseCoveringSelect(t, `SELECT id FROM docs WHERE MATCH(content) AGAINST('数据')`), nil)
	if err != nil {
		t.Fatalf("ngram FTS select: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("ngram FTS select = %v, want [[1]]", rows)
	}
	if cat.FTSIndexPrunes() != prunesBefore+1 {
		t.Fatalf("expected ngram FTS query to use postings pruning")
	}

	// ReadSnapshot (REPEATABLE READ) must NOT observe rows committed after snapshot.
	snap, ok := cat.BeginReadSnapshot([]string{"docs"})
	if !ok {
		t.Fatalf("BeginReadSnapshot failed")
	}
	defer snap.Release()

	// Commit a new row matching '网络' AFTER the snapshot was taken.
	mustExecFTSSQL(t, cat, `INSERT INTO docs VALUES (3, '网络传输')`)

	unbind := snap.Bind()
	_, rows, err = cat.Select(parseCoveringSelect(t, `SELECT id FROM docs WHERE MATCH(content) AGAINST('网络') ORDER BY id ASC`), nil)
	unbind()
	if err != nil {
		t.Fatalf("snapshot FTS select: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("snapshot FTS leaked post-snapshot row: got %v, want [[2]]", rows)
	}
}

// Without postings (past the memory bound) the relevance statistics read
// the table once for every word, not once per word.
func TestFTSStatsWithoutPostingsReadOnce(t *testing.T) {
	cat := newCoveringTestCatalog(t)
	mustExecFTSSQL(t, cat, `CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)`)
	if err := cat.CreateFTSIndex("ft_notes", "notes", []string{"body"}); err != nil {
		t.Fatalf("CreateFTSIndex: %v", err)
	}
	mustExecFTSSQL(t, cat, `INSERT INTO notes VALUES (1, 'alpha beta'), (2, 'beta gamma'), (3, 'gamma delta'), (4, 'delta alpha')`)
	sql := `SELECT id, MATCH(body) AGAINST('alpha gamma delta') AS r FROM notes WHERE id > 0 ORDER BY r DESC`
	scans := func() int64 {
		before := cat.selectScans.Load()
		if _, _, err := cat.Select(parseCoveringSelect(t, sql), nil); err != nil {
			t.Fatal(err)
		}
		return cat.selectScans.Load() - before
	}
	withPostings := scans()
	old := SetFTSPostingsMaxBytes(1)
	defer SetFTSPostingsMaxBytes(old)
	cat.dropFTSPostings("ft_notes")
	without := scans()
	restore := SetFullTextStatsByWord(false)
	byScan := scans()
	restore()
	if without != byScan {
		t.Fatalf("without postings %d full reads, the scan's statistics %d (with postings %d)", without, byScan, withPostings)
	}
}
