package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// ALTER TABLE ADD COLUMN writes the rows it backfills a chunk at a time
// while it scans, and its undo strips the column from the rows instead of
// restoring saved copies (catalog_alter_add_rows.go). Past several chunks
// the column is filled, a ROLLBACK of a transaction that added it gives
// the rows back as they were, and a backfill failing after chunks were
// written (a DEFAULT dividing by zero at one row) leaves the rows as they
// were; in every case the column can be added again and CHECK TABLE is
// clean.
func TestAddColumnBackfillInChunks(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "a.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) error {
		_, err := db.Exec(ctx, q)
		return err
	}
	must := func(q string) {
		t.Helper()
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	query := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		return fmt.Sprint(rows.columns, rows.rows)
	}
	must("CREATE TABLE ac (id INT PRIMARY KEY, b INT, s VARCHAR(20), KEY kb (b))")
	const n = 10000
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO ac VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, 's%d')", j, j, j)
		}
		must(sb.String())
	}
	must("DELETE FROM ac WHERE id % 10 = 3") // tombstones keep their versions
	before := query("SELECT * FROM ac ORDER BY id")
	check := func(when string) {
		t.Helper()
		if got := query("SELECT * FROM ac ORDER BY id"); got != before {
			t.Fatalf("%s: rows changed (%d vs %d bytes)", when, len(got), len(before))
		}
		if got := query("CHECK TABLE ac"); !strings.Contains(got, "OK") {
			t.Fatalf("%s: CHECK TABLE %s", when, got)
		}
	}

	tx, err := db.Begin(context.Background()) // the embedded API keeps DDL transactional
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(context.Background(), "ALTER TABLE ac ADD COLUMN x INT NOT NULL DEFAULT 7"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check("after ROLLBACK")

	if err := exec("ALTER TABLE ac ADD COLUMN y INT DEFAULT (100 DIV (b - 6000))"); err == nil {
		t.Fatal("a DEFAULT dividing by zero at b = 6000 did not fail the ALTER")
	}
	check("after a failed backfill")

	must("ALTER TABLE ac ADD COLUMN x INT NOT NULL DEFAULT 7")
	if got := query("SELECT COUNT(*), SUM(x), MIN(x) FROM ac"); got != "[COUNT(*) SUM(x) MIN(x)] [[9000 63000 7]]" {
		t.Fatalf("after ADD COLUMN: %s", got)
	}
	must("ALTER TABLE ac ADD COLUMN z VARCHAR(5) DEFAULT 'zz'")
	if got := query("SELECT id, b, s, x, z FROM ac WHERE id IN (0, 4999, 9999) ORDER BY id"); got != "[id b s x z] [[0 0 s0 7 zz] [4999 4999 s4999 7 zz] [9999 9999 s9999 7 zz]]" {
		t.Fatalf("after two ADD COLUMNs: %s", got)
	}
	if got := query("CHECK TABLE ac"); !strings.Contains(got, "OK") {
		t.Fatalf("CHECK TABLE %s", got)
	}
}
