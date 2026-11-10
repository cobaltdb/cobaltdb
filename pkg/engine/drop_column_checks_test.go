package engine

import (
	"context"
	"strings"
	"testing"
)

// MySQL drops a column's single-column CHECK constraints with it (ALTER
// TABLE ... DROP COLUMN) and refuses only when a CHECK also reads another
// column (3959); CobaltDB refused for every CHECK that read the column,
// which broke migrations that drop such a column. CHECKs are listed by
// name, ignoring case, as MySQL lists them.
func TestDropColumnTakesItsChecks(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(q string) error {
		_, err := db.Exec(ctx, q)
		return err
	}
	ddl := func(table string) string {
		t.Helper()
		rows, err := db.Query(ctx, "SHOW CREATE TABLE "+table)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var name, text string
		if !rows.Next() || rows.Scan(&name, &text) != nil {
			t.Fatal("no SHOW CREATE TABLE")
		}
		return text
	}
	if err := exec("CREATE TABLE d1 (a INT, b INT, CONSTRAINT zz CHECK (a < 9), CHECK (b > 0), CONSTRAINT aa CHECK (a > 0), CONSTRAINT B_chk CHECK (b < 99))"); err != nil {
		t.Fatal(err)
	}
	if got := ddl("d1"); !strings.Contains(got, "CONSTRAINT `aa` CHECK ((`a` > 0)),\n  CONSTRAINT `B_chk` CHECK ((`b` < 99)),\n  CONSTRAINT `d1_chk_1` CHECK ((`b` > 0)),\n  CONSTRAINT `zz` CHECK ((`a` < 9))") {
		t.Errorf("CHECK order:\n%s", got)
	}
	if err := exec("ALTER TABLE d1 DROP COLUMN a"); err != nil {
		t.Fatalf("DROP COLUMN a: %v", err)
	}
	got := ddl("d1")
	if strings.Contains(got, "`aa`") || strings.Contains(got, "`zz`") || !strings.Contains(got, "CONSTRAINT `d1_chk_1` CHECK ((`b` > 0))") {
		t.Errorf("after DROP COLUMN a:\n%s", got)
	}
	if err := exec("INSERT INTO d1 (b) VALUES (0)"); err == nil {
		t.Error("remaining CHECK on b not enforced")
	}
	if err := exec("CREATE TABLE d3 (a INT, b INT, CHECK (a > 0), CONSTRAINT both_c CHECK (a < b))"); err != nil {
		t.Fatal(err)
	}
	if err := exec("ALTER TABLE d3 DROP COLUMN a"); err == nil || !strings.Contains(err.Error(), "'both_c'") {
		t.Errorf("DROP COLUMN read by a two-column CHECK: %v", err)
	}
	// Inside a transaction the dropped CHECKs come back on ROLLBACK.
	if err := exec("CREATE TABLE d4 (a INT, b INT, CONSTRAINT ca CHECK (a > 0))"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE d4 DROP COLUMN a"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := ddl("d4"); !strings.Contains(got, "CONSTRAINT `ca` CHECK ((`a` > 0))") {
		t.Errorf("after ROLLBACK:\n%s", got)
	}
}
