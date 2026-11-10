package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// One tenant's rows by an index (company_id, ...): a primary key IN list
// wins over the tenant equality (`company_id = ? AND id IN (...)` read the
// tenant's rows), `company_id = ? AND created_at BETWEEN ...` reads the
// index range under the prefix, and `company_id = ? ORDER BY created_at
// DESC LIMIT n` walks it (both read and sorted every row of the tenant).
// Results match the same queries answered without the index, NULLs and
// ties included.
func TestCompositeOrderedWalkAndRange(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, company_id INT NOT NULL, status VARCHAR(10) NOT NULL, created_at DATETIME NULL, KEY cc (company_id, created_at), KEY cs (company_id, status, created_at))")
	var sb strings.Builder
	for n := 0; n < 3000; n++ {
		if n > 0 {
			sb.WriteString(",")
		}
		created := fmt.Sprintf("'2024-01-%02d %02d:00:00'", n%28+1, n%24)
		if n%50 == 0 {
			created = "NULL"
		}
		fmt.Fprintf(&sb, "(%d, %d, '%s', %s)", n, n%3, []string{"open", "paid"}[n%2], created)
	}
	mustExec(t, db, ctx, "INSERT INTO c VALUES "+sb.String())
	explainRows := func(q string) string {
		rows, err := db.Query(ctx, "EXPLAIN "+q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			return ""
		}
		var id, parent, op, detail, cost, n interface{}
		if err := rows.Scan(&id, &parent, &op, &detail, &cost, &n); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(n)
	}
	for _, c := range []struct{ q, rows string }{
		{"SELECT * FROM c WHERE company_id = 0 AND id IN (3, 6, 7)", "3"},
		{"SELECT * FROM c WHERE company_id = 1 AND id = 4", "1"},
		{"SELECT * FROM c WHERE company_id = 1 AND created_at BETWEEN '2024-01-05' AND '2024-01-06'", "70"}, // the two days' rows: a superset
	} {
		if got := explainRows(c.q); got != c.rows {
			t.Errorf("EXPLAIN %s: rows %s, want %s", c.q, got, c.rows)
		}
	}
	// Same results as without the index (an expression ORDER BY / WHERE
	// cannot use it).
	for _, p := range [][2]string{
		{"SELECT id FROM c WHERE company_id = 0 AND id IN (3, 6, 7) ORDER BY id", "SELECT id FROM c WHERE company_id + 0 = 0 AND id IN (3, 6, 7) ORDER BY id"},
		{"SELECT id FROM c WHERE company_id = 1 AND created_at >= '2024-01-05' AND created_at < '2024-01-06' ORDER BY id", "SELECT id FROM c WHERE company_id + 0 = 1 AND created_at >= '2024-01-05' AND created_at < '2024-01-06' ORDER BY id"},
		{"SELECT id, created_at FROM c WHERE company_id = 2 ORDER BY created_at DESC LIMIT 15", "SELECT id, created_at FROM c WHERE company_id + 0 = 2 ORDER BY created_at DESC, id DESC LIMIT 15"},
		{"SELECT id, created_at FROM c WHERE company_id = 2 ORDER BY created_at LIMIT 25", "SELECT id, created_at FROM c WHERE company_id + 0 = 2 ORDER BY created_at, id LIMIT 25"},
		{"SELECT id FROM c WHERE company_id = 1 AND status = 'paid' ORDER BY created_at DESC LIMIT 5 OFFSET 3", "SELECT id FROM c WHERE company_id + 0 = 1 AND status = 'paid' ORDER BY created_at DESC, id DESC LIMIT 5 OFFSET 3"},
	} {
		if got, want := rowsToStr(t, db, ctx, p[0]), rowsToStr(t, db, ctx, p[1]); got != want {
			t.Errorf("%s\n got %s\nwant %s", p[0], got, want)
		}
	}
}
