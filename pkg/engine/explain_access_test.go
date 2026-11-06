package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// EXPLAIN printed "Seq Scan" with a guessed 1,000 rows for every table,
// also when the query read one row through an index: it asked the
// optimizer package, which the read paths do not use.
func TestExplainReportsActualAccessPath(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE ea (id INTEGER PRIMARY KEY, email TEXT, n INTEGER)",
		"CREATE INDEX ea_email ON ea(email)",
		"CREATE TABLE eb (id INTEGER PRIMARY KEY, a_id INTEGER, x INTEGER)",
		"CREATE INDEX eb_a ON eb(a_id)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 50; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO ea VALUES (?, ?, ?)", i, fmt.Sprintf("u%d@x", i), i%5); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "INSERT INTO eb VALUES (?, ?, ?)", i, i, i); err != nil {
			t.Fatal(err)
		}
	}
	plan := func(sql string) string {
		rows, err := db.Query(ctx, "EXPLAIN "+sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var id, parent, n int64
			var op, detail, cost string
			if err := rows.Scan(&id, &parent, &op, &detail, &cost, &n); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%s[%s]=%d", op, detail, n))
		}
		return strings.Join(out, " ")
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT * FROM ea WHERE email = 'u7@x'", "Index Scan[ea (index: ea_email)]=1"},
		{"SELECT * FROM ea a WHERE a.id = 3", "Index Scan[a (index: PRIMARY)]=1"},
		{"SELECT * FROM ea WHERE n = 2", "Seq Scan[ea]=50"},
		{"SELECT * FROM ea", "Seq Scan[ea]=50"},
		{"SELECT * FROM eb JOIN ea ON ea.id = eb.a_id WHERE eb.x = 4", "Index Lookup[ea (index: PRIMARY)]"},
		// The WHERE narrows the joined table only: eb is read through its
		// ON column's index for the ea rows found.
		{"SELECT * FROM eb JOIN ea ON ea.id = eb.a_id WHERE ea.email = 'u7@x'", "Index Scan[eb (index: eb_a)]=1"},
		{"DELETE FROM ea WHERE email = 'u9@x'", "Index Scan[ea (index: ea_email)]=1"},
		{"UPDATE ea SET n = 0 WHERE n = 1", "Seq Scan[ea]=50"},
	} {
		if got := plan(tc.sql); !strings.Contains(got, tc.want) {
			t.Errorf("%s:\n got %s\nwant %s", tc.sql, got, tc.want)
		}
	}
}

// information_schema.TABLES.TABLE_ROWS was NULL, so MySQL GUI clients
// showed no table sizes.
func TestInformationSchemaTableRows(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE tr (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 7; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO tr VALUES (?, 'x')", i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "DELETE FROM tr WHERE id <= 2"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT TABLE_ROWS FROM information_schema.tables WHERE table_name = 'tr'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n interface{}
	if !rows.Next() {
		t.Fatal("no row")
	}
	if err := rows.Scan(&n); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(n) != "5" {
		t.Fatalf("TABLE_ROWS = %v, want 5", n)
	}
}
