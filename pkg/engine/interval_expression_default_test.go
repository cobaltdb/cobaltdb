package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// INTERVAL arithmetic in a stored expression was written by exprToSQL's
// %v fallback, so `d + INTERVAL 1 DAY` as a generated column was refused
// ("unsupported expression") and a DEFAULT (NOW() + INTERVAL 2 HOUR)
// could not be evaluated. Expression defaults are shown as MySQL shows
// them: DEFAULT (now()), not DEFAULT CURRENT_TIMESTAMP, and
// COLUMN_DEFAULT in canonical form with EXTRA DEFAULT_GENERATED.
func TestIntervalAndExpressionDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ivl.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE iv (id INT, d DATE, e DATE AS (d + INTERVAL 1 DAY), f DATETIME DEFAULT (CURRENT_TIMESTAMP + INTERVAL 2 HOUR), " +
			"c DATETIME DEFAULT (NOW()), a INT DEFAULT (10 * 2), CHECK (d < '2100-01-01' + INTERVAL 1 YEAR))",
		"INSERT INTO iv (id, d) VALUES (1, '2024-01-31')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "INSERT INTO iv (id, d) VALUES (2, '2024-02-28')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO iv (id, d) VALUES (3, '2101-06-01')"); err == nil {
		t.Error("CHECK with INTERVAL not enforced")
	}
	rows, err := db.Query(ctx, "SELECT e, IF(f > c, 1, 0), a FROM iv ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var e string
		var later, a int
		if err := rows.Scan(&e, &later, &a); err != nil {
			t.Fatal(err)
		}
		got = append(got, strings.Join([]string{e, strings.Repeat("y", later), strings.Repeat("a", a/10)}, "|"))
	}
	rows.Close()
	if strings.Join(got, ",") != "2024-02-01|y|aa,2024-02-29|y|aa" {
		t.Errorf("rows = %v", got)
	}
	rows, err = db.Query(ctx, "SHOW CREATE TABLE iv")
	if err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if !rows.Next() || rows.Scan(&name, &ddl) != nil {
		t.Fatal("no SHOW CREATE TABLE")
	}
	rows.Close()
	for _, want := range []string{
		"`e` date GENERATED ALWAYS AS ((`d` + interval 1 day)) VIRTUAL",
		"`f` datetime DEFAULT ((now() + interval 2 hour))",
		"`c` datetime DEFAULT (now())",
		"`a` int DEFAULT ((10 * 2))",
		"CHECK ((`d` < (_utf8mb4'2100-01-01' + interval 1 year)))",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
}
