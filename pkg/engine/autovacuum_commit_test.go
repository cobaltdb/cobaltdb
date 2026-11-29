package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// On a disk database every DELETE commits through a transaction, and the
// commit path never counted the tombstones it wrote, so autovacuum never
// found a table to vacuum: deleted rows stayed in memory and on disk for
// good (a table with 2,000 live rows held 31,000 entries after a few
// minutes of churn). A reopened database did not count them either.
func TestAutoVacuumSeesCommittedDeletes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "av.db")
	opts := DefaultOptions()
	opts.Maintenance.EnableAutoVacuum = false
	db, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE av (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 100; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO av VALUES (?, 'x')", i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "DELETE FROM av WHERE id <= 60"); err != nil {
		t.Fatal(err)
	}
	if r := db.catalog.GetDeadTupleRatio("av"); r < 0.5 || r > 0.7 {
		t.Fatalf("dead tuple ratio after committed deletes = %v, want 0.6", r)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.waitDeadTupleCount() // counted in the background after an open
	if r := db.catalog.GetDeadTupleRatio("av"); r < 0.5 || r > 0.7 {
		t.Fatalf("dead tuple ratio after reopen = %v, want 0.6", r)
	}
	if err := db.runAutoVacuumJob(0.2); err != nil {
		t.Fatal(err)
	}
	if r := db.catalog.GetDeadTupleRatio("av"); r != 0 {
		t.Fatalf("dead tuple ratio after vacuum = %v, want 0", r)
	}
	rows, err := db.Query(ctx, "SELECT COUNT(*), MIN(id) FROM av")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n, lo int64
	if !rows.Next() {
		t.Fatal("no row")
	}
	if err := rows.Scan(&n, &lo); err != nil {
		t.Fatal(err)
	}
	if n != 40 || lo != 61 {
		t.Fatalf("after vacuum: count %d min %d, want 40 61", n, lo)
	}
	// With no dead tuples counted, TABLE_ROWS is the tree's entry count.
	tr, err := db.Query(ctx, "SELECT TABLE_ROWS FROM information_schema.tables WHERE table_name = 'av'")
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	var size int64
	if !tr.Next() {
		t.Fatal("no TABLE_ROWS")
	}
	if err := tr.Scan(&size); err != nil {
		t.Fatal(err)
	}
	if size != 40 {
		t.Fatalf("tree holds %d entries after vacuum, want 40", size)
	}
}
