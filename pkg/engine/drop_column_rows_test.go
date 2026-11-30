package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// ALTER TABLE DROP COLUMN writes the rows it rewrites a chunk at a time
// while it scans, and its undo puts each row's dropped value back instead
// of restoring saved copies of the rows (catalog_alter_drop_rows.go).
// Past several chunks the column is gone, a ROLLBACK of a transaction that
// dropped it (and a DROP COLUMN failing after its rows were rewritten: the
// narrowed UNIQUE key repeats) gives the rows back as they were, values of
// every kind included, and CHECK TABLE stays clean.
func TestDropColumnRewritesInChunks(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "d.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	must := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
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
	must("CREATE TABLE dc (id INT PRIMARY KEY, a INT, s VARCHAR(20), d DECIMAL(30,10), " +
		"bin VARBINARY(8), j JSON, f DOUBLE, KEY ka (a), UNIQUE KEY us (a, s))")
	const n = 10000
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO dc VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			s := fmt.Sprintf("'s%d'", j)
			if j%7 == 0 {
				s = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %d, %s, 12345678901234567890.%010d, x'00ff%04x', '{\"k\": %d}', %d.25)",
				j, j/2, s, j, j, j, j)
		}
		must(sb.String())
	}
	must("DELETE FROM dc WHERE id % 10 = 3") // tombstones keep their versions
	before := query("SELECT * FROM dc ORDER BY id")
	check := func(when string) {
		t.Helper()
		if got := query("SELECT * FROM dc ORDER BY id"); got != before {
			t.Fatalf("%s: rows changed (%d vs %d bytes)", when, len(got), len(before))
		}
		if got := query("CHECK TABLE dc"); !strings.Contains(got, "OK") {
			t.Fatalf("%s: CHECK TABLE %s", when, got)
		}
	}

	for _, col := range []string{"d", "bin", "j", "f"} {
		tx, err := db.Begin(context.Background()) // the embedded API keeps DDL transactional
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(context.Background(), "ALTER TABLE dc DROP COLUMN "+col); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		check("after ROLLBACK of DROP COLUMN " + col)
	}

	// Without s, UNIQUE (a, s) narrows to (a), which repeats: the ALTER
	// fails after the rows were rewritten.
	if _, err := db.Exec(ctx, "ALTER TABLE dc DROP COLUMN s"); err == nil {
		t.Fatal("dropping s did not fail on the repeating UNIQUE (a)")
	}
	check("after a failed DROP COLUMN")

	must("ALTER TABLE dc DROP COLUMN bin")
	must("ALTER TABLE dc DROP COLUMN d")
	if got := query("SELECT id, a, s, j, f FROM dc WHERE id IN (0, 4999, 9999) ORDER BY id"); got != `[id a s j f] [[0 0 <nil> {"k": 0} 0.25] [4999 2499 s4999 {"k": 4999} 4999.25] [9999 4999 s9999 {"k": 9999} 9999.25]]` {
		t.Fatalf("after DROP COLUMNs: %s", got)
	}
	if got := query("SELECT COUNT(*) FROM dc"); got != "[COUNT(*)] [[9000]]" {
		t.Fatalf("after DROP COLUMNs: %s", got)
	}
	if got := query("CHECK TABLE dc"); !strings.Contains(got, "OK") {
		t.Fatalf("CHECK TABLE %s", got)
	}
}

// ALTER TABLE MODIFY and FIRST/AFTER write the rows they rewrite a chunk
// at a time too; MODIFY's undo puts back the old values of the column and
// the generated columns reading it, and a moved column's undo moves the
// values back (catalog_alter_row_undo.go). A ROLLBACK of either, and a
// MODIFY failing at a row after earlier chunks were written, leave the
// rows and indexes as they were.
func TestModifyAndMoveColumnRewriteInChunks(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "m.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	must := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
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
	must("CREATE TABLE mc (id INT PRIMARY KEY, a INT, s VARCHAR(20), " +
		"g VARCHAR(30) AS (CONCAT(a, 'x')) STORED, KEY ka (a), KEY kg (g))")
	const n = 10000
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO mc (id, a, s) VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			a := j
			if j >= 8000 {
				a = 1000000 + j // too long for VARCHAR(5)
			}
			fmt.Fprintf(&sb, "(%d, %d, 's%d')", j, a, j)
		}
		must(sb.String())
	}
	must("DELETE FROM mc WHERE id % 10 = 3")
	const all = "SELECT * FROM mc ORDER BY id"
	before := query(all)
	byIndex := query("SELECT id FROM mc WHERE g = '77x'") + query("SELECT id FROM mc WHERE a = 77")
	check := func(when string) {
		t.Helper()
		if got := query(all); got != before {
			t.Fatalf("%s: rows changed (%d vs %d bytes)", when, len(got), len(before))
		}
		if got := query("SELECT id FROM mc WHERE g = '77x'") + query("SELECT id FROM mc WHERE a = 77"); got != byIndex {
			t.Fatalf("%s: index lookups %s, want %s", when, got, byIndex)
		}
		if got := query("CHECK TABLE mc"); !strings.Contains(got, "OK") {
			t.Fatalf("%s: CHECK TABLE %s", when, got)
		}
	}

	for _, alter := range []string{
		"ALTER TABLE mc MODIFY a DECIMAL(12,1)", // g becomes '77.0x'
		"ALTER TABLE mc MODIFY s VARCHAR(20) FIRST",
		"ALTER TABLE mc MODIFY id INT AFTER g",
	} {
		tx, err := db.Begin(context.Background()) // the embedded API keeps DDL transactional
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(context.Background(), alter); err != nil {
			t.Fatalf("%s: %v", alter, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		check("after ROLLBACK of " + alter)
	}

	// Rows 0..7999 convert and are written in chunks; row 8000 is too long.
	if _, err := db.Exec(ctx, "ALTER TABLE mc MODIFY a VARCHAR(5)"); err == nil {
		t.Fatal("MODIFY a VARCHAR(5) did not fail on a seven-digit value")
	}
	check("after a failed MODIFY")

	must("ALTER TABLE mc MODIFY a DECIMAL(12,1)")
	must("ALTER TABLE mc MODIFY s VARCHAR(20) FIRST")
	if got := query("SELECT * FROM mc WHERE id IN (77, 9999) ORDER BY id"); got != "[s id a g] [[s77 77 77 77.0x] [s9999 9999 1009999 1009999.0x]]" {
		t.Fatalf("after MODIFY and FIRST: %s", got)
	}
	if got := query("SELECT id FROM mc WHERE g = '77.0x'"); got != "[id] [[77]]" {
		t.Fatalf("index lookup after MODIFY: %s", got)
	}
	if got := query("CHECK TABLE mc"); !strings.Contains(got, "OK") {
		t.Fatalf("CHECK TABLE %s", got)
	}
}
