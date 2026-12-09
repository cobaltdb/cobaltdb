package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestSetOpAllOrderMatchesMySQL checks INTERSECT ALL and EXCEPT ALL row
// order against MySQL 8.4's: each distinct left key once, in the order
// the keys first appear, its first row repeated min(left, right) or
// left - right times. Top-level and derived, streamed and held, with the
// held rows in memory and spilled.
func TestSetOpAllOrderMatchesMySQL(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "a.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, s := range []string{
		"CREATE TABLE l (n INT PRIMARY KEY, v INT)",
		"CREATE TABLE r (n INT PRIMARY KEY, v INT)",
		"INSERT INTO l VALUES (1,5),(2,3),(3,5),(4,7),(5,3),(6,5),(7,9),(8,7)",
		"INSERT INTO r VALUES (1,7),(2,5),(3,5),(4,3),(5,9),(6,9),(7,7)",
		"CREATE TABLE cl (n INT PRIMARY KEY, s VARCHAR(5) COLLATE utf8mb4_general_ci)",
		"CREATE TABLE cr (n INT PRIMARY KEY, s VARCHAR(5) COLLATE utf8mb4_general_ci)",
		"INSERT INTO cl VALUES (1,'b'),(2,'a'),(3,'A'),(4,'B'),(5,'a'),(6,'c'),(7,'A')",
		"INSERT INTO cr VALUES (1,'A'),(2,'a'),(3,'a'),(4,'B'),(5,'b')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// MySQL 8.4's results.
	cases := []struct{ q, want string }{
		{"SELECT v FROM l INTERSECT ALL SELECT v FROM r", "5 5 3 7 7 9"},
		{"SELECT v FROM l EXCEPT ALL SELECT v FROM r", "5 3"},
		{"SELECT v FROM l INTERSECT SELECT v FROM r", "5 3 7 9"},
		{"SELECT v FROM l EXCEPT SELECT v FROM r", ""},
		{"SELECT v FROM l INTERSECT ALL SELECT v FROM r INTERSECT ALL SELECT v FROM l", "5 5 3 7 7 9"},
		{"SELECT v FROM l EXCEPT ALL SELECT v FROM r EXCEPT ALL SELECT 7", "5 3"},
		{"SELECT s FROM cl INTERSECT ALL SELECT s FROM cr", "b b a a a"},
		{"SELECT s FROM cl EXCEPT ALL SELECT s FROM cr", "a c"},
		{"SELECT s FROM cl EXCEPT ALL SELECT 'b'", "b a a a a c"},
	}
	show := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for _, r := range rows.rows {
			out = append(out, fmt.Sprint(r[0]))
		}
		return strings.Join(out, " ")
	}
	check := func(mode string) {
		t.Helper()
		for _, c := range cases {
			for _, q := range []string{c.q, "SELECT * FROM (" + c.q + ") d"} {
				if got := show(q); got != c.want {
					t.Errorf("%s: %s: got %q, want %q", mode, q, got, c.want)
				}
			}
		}
	}
	check("streamed")
	spills := catalog.UnionSpillCount()
	restore := catalog.SetUnionSpillBytes(1)
	check("spilled")
	restore()
	if catalog.UnionSpillCount() == spills {
		t.Error("no held rows spilled")
	}
	restore = catalog.SetUnionStreaming(false)
	check("held")
	restore()
}
