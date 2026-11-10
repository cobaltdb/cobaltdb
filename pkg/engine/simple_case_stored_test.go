package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// A simple CASE (`CASE a WHEN 1 THEN ...`) in a generated column or CHECK
// was stored as `CASE a WHEN (a = 1) ...` (the parser's condition written
// back), which reads a = (a = 1): only a value equal to its own
// comparison matched, so a = 2 computed the ELSE branch and the CHECK
// below accepted 5.
func TestSimpleCaseInStoredExpressions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "case.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE g (a INT, c VARCHAR(9) AS (CASE a WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'x' END) STORED, " +
			"CHECK (CASE a WHEN 5 THEN 0 ELSE 1 END = 1))",
		"INSERT INTO g (a) VALUES (1), (2), (3)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(when string) {
		t.Helper()
		if _, err := db.Exec(ctx, "INSERT INTO g (a) VALUES (5)"); err == nil {
			t.Errorf("%s: CHECK accepted 5", when)
		}
		rows, err := db.Query(ctx, "SELECT c FROM g ORDER BY a")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var c string
			if err := rows.Scan(&c); err != nil {
				t.Fatal(err)
			}
			got = append(got, c)
		}
		if strings.Join(got, ",") != "one,two,x" {
			t.Errorf("%s: c = %v", when, got)
		}
	}
	check("before reopen")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check("after reopen")
	rows, err := db.Query(ctx, "SHOW CREATE TABLE g")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var name, ddl string
	if !rows.Next() || rows.Scan(&name, &ddl) != nil {
		t.Fatal("no SHOW CREATE TABLE")
	}
	if !strings.Contains(ddl, "(case `a` when 1 then _utf8mb4'one' when 2 then _utf8mb4'two' else _utf8mb4'x' end)) STORED") {
		t.Errorf("SHOW CREATE TABLE: %s", ddl)
	}
}
