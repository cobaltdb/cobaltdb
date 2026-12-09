package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestWindowOrderByTiesKeepWindowOrder checks queries with window
// functions and an ORDER BY against MySQL 8.4's results: rows the ORDER
// BY finds equal come in the window's order (partitions by key, then
// the window's ORDER BY), as MySQL sorts the windowed rows. They came in
// table order. Run held, and with the window streaming off.
func TestWindowOrderByTiesKeepWindowOrder(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, s := range []string{
		"CREATE TABLE wt (id INT PRIMARY KEY, g INT, v INT)",
		"INSERT INTO wt VALUES (1,1,5),(2,2,3),(3,1,1),(4,2,4),(5,1,2),(6,2,6),(7,1,0)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// MySQL 8.4's results.
	cases := []struct{ q, want string }{
		{"SELECT id, g, ROW_NUMBER() OVER (ORDER BY v) rn FROM wt ORDER BY g", "7 1 1|3 1 2|5 1 3|1 1 6|2 2 4|4 2 5|6 2 7"},
		{"SELECT id, g, ROW_NUMBER() OVER (ORDER BY v DESC) rn FROM wt ORDER BY g", "1 1 2|5 1 5|3 1 6|7 1 7|6 2 1|4 2 3|2 2 4"},
		{"SELECT id, g, SUM(v) OVER (PARTITION BY g ORDER BY id DESC) FROM wt ORDER BY g", "7 1 0|5 1 2|3 1 3|1 1 8|6 2 6|4 2 10|2 2 13"},
		{"WITH c AS (SELECT id, g, v FROM wt) SELECT id, g, ROW_NUMBER() OVER (ORDER BY v) FROM c ORDER BY g", "7 1 1|3 1 2|5 1 3|1 1 6|2 2 4|4 2 5|6 2 7"},
		{"SELECT id, g FROM wt ORDER BY g, ROW_NUMBER() OVER (ORDER BY v DESC) DESC", "7 1|3 1|5 1|1 1|2 2|4 2|6 2"},
		{"SELECT id, g, RANK() OVER (PARTITION BY g ORDER BY v) r FROM wt ORDER BY r LIMIT 4", "7 1 1|2 2 1|3 1 2|4 2 2"},
	}
	check := func(mode string) {
		t.Helper()
		for _, c := range cases {
			rows, err := db.Query(ctx, c.q)
			if err != nil {
				t.Fatalf("%s: %v", c.q, err)
			}
			var out []string
			for _, r := range rows.rows {
				parts := make([]string, len(r))
				for i, v := range r {
					parts[i] = fmt.Sprint(v)
				}
				out = append(out, strings.Join(parts, " "))
			}
			rows.Close()
			if got := strings.Join(out, "|"); got != c.want {
				t.Errorf("%s: %s: got %q, want %q", mode, c.q, got, c.want)
			}
		}
	}
	check("default")
	defer catalog.SetWindowStreaming(false)()
	check("window streaming off")
}
