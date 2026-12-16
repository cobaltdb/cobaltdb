package catalog

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func setupCoveringBenchCatalog(b *testing.B, rows int) *Catalog {
	b.Helper()
	be := storage.NewMemory()
	pool := storage.NewBufferPool(4096, be)
	b.Cleanup(func() { _ = pool.Close() })
	tree, err := btree.NewBTree(pool)
	if err != nil {
		b.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)
	ctx := context.Background()

	exec := func(sql string) {
		stmt, err := query.Parse(sql)
		if err != nil {
			b.Fatalf("parse %q: %v", sql, err)
		}
		switch s := stmt.(type) {
		case *query.CreateTableStmt:
			if err := cat.CreateTable(s); err != nil {
				b.Fatalf("CreateTable: %v", err)
			}
		case *query.CreateIndexStmt:
			if err := cat.CreateIndex(s); err != nil {
				b.Fatalf("CreateIndex: %v", err)
			}
		case *query.InsertStmt:
			if _, _, err := cat.Insert(ctx, s, nil); err != nil {
				b.Fatalf("Insert: %v", err)
			}
		}
	}

	exec(`CREATE TABLE bench_orders (
		id INT PRIMARY KEY,
		company_id INT NOT NULL,
		amount INT NOT NULL,
		created_at DATETIME NOT NULL,
		payload TEXT
	)`)
	exec(`CREATE INDEX idx_bench_comp_amt ON bench_orders (company_id, amount)`)
	exec(`CREATE INDEX idx_bench_comp_created ON bench_orders (company_id, created_at)`)

	payload := strings.Repeat("x", 256)
	for i := 1; i <= rows; i++ {
		comp := (i % 20) + 1
		day := (i % 28) + 1
		exec(fmt.Sprintf(`INSERT INTO bench_orders VALUES (%d, %d, %d, '2026-01-%02d 12:00:00', '%s')`, i, comp, i*10, day, payload))
	}
	return cat
}

func BenchmarkCoveringIndexSelect(b *testing.B) {
	cat := setupCoveringBenchCatalog(b, 4000)
	stmt, _ := query.Parse(`SELECT id, amount FROM bench_orders WHERE company_id = 7`)
	sel := stmt.(*query.SelectStmt)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := cat.Select(sel, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNonCoveringIndexSelect(b *testing.B) {
	cat := setupCoveringBenchCatalog(b, 4000)
	stmt, _ := query.Parse(`SELECT id, amount, payload FROM bench_orders WHERE company_id = 7`)
	sel := stmt.(*query.SelectStmt)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := cat.Select(sel, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoveringCompositeCount(b *testing.B) {
	cat := setupCoveringBenchCatalog(b, 4000)
	stmt, _ := query.Parse(`SELECT COUNT(*) FROM bench_orders WHERE company_id = 7`)
	sel := stmt.(*query.SelectStmt)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := cat.Select(sel, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCoveringOrderedLimit(b *testing.B) {
	cat := setupCoveringBenchCatalog(b, 4000)
	stmt, _ := query.Parse(`SELECT id, created_at FROM bench_orders WHERE company_id = 7 ORDER BY created_at DESC LIMIT 20`)
	sel := stmt.(*query.SelectStmt)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := cat.Select(sel, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFTSLivePostingsSearch(b *testing.B) {
	be := storage.NewMemory()
	pool := storage.NewBufferPool(4096, be)
	b.Cleanup(func() { _ = pool.Close() })
	tree, err := btree.NewBTree(pool)
	if err != nil {
		b.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)
	ctx := context.Background()

	ct, _ := query.Parse(`CREATE TABLE bench_docs (id INT PRIMARY KEY, body TEXT)`)
	if err := cat.CreateTable(ct.(*query.CreateTableStmt)); err != nil {
		b.Fatal(err)
	}
	if err := cat.CreateFTSIndex("ft_bench", "bench_docs", []string{"body"}); err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= 4000; i++ {
		body := "regular operational document text with common words"
		if i%500 == 0 {
			body = "cobaltdb specialized needle document for fast postings lookup"
		}
		ins, _ := query.Parse(fmt.Sprintf(`INSERT INTO bench_docs VALUES (%d, '%s')`, i, body))
		if _, _, err := cat.Insert(ctx, ins.(*query.InsertStmt), nil); err != nil {
			b.Fatal(err)
		}
	}
	stmt, _ := query.Parse(`SELECT id FROM bench_docs WHERE MATCH(body) AGAINST('needle')`)
	sel := stmt.(*query.SelectStmt)
	// Warm postings cache once.
	if _, _, err := cat.Select(sel, nil); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := cat.Select(sel, nil); err != nil {
			b.Fatal(err)
		}
	}
}
