package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Equalities on leading columns of a composite primary key read one row
// (all columns) or a key range (a prefix): Laravel's taggables pivot,
// PRIMARY KEY (tag_id, taggable_id, taggable_type), was read whole for
// `tag_id = ?` and even for a lookup by the whole key (a join through it
// took 261 ms at 100,000 rows, 23 ms now). Results include the
// transaction's own rows.
func TestCompositePrimaryKeyLookup(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tg (tag_id INT NOT NULL, taggable_id INT NOT NULL, taggable_type VARCHAR(20) NOT NULL, PRIMARY KEY (tag_id, taggable_id, taggable_type))")
	var sb strings.Builder
	for n := 0; n < 3000; n++ {
		if n > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, %d, 'Post'), (%d, %d, 'Video')", n%30, n, n%30, n)
	}
	mustExec(t, db, ctx, "INSERT INTO tg VALUES "+sb.String())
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
	for _, c := range []struct{ q, rows, want string }{
		{"SELECT COUNT(*) FROM tg WHERE tag_id = 7", "200", "200"},
		{"SELECT COUNT(*) FROM tg WHERE tag_id = 7 AND taggable_id = 37", "2", "2"},
		{"SELECT taggable_type FROM tg WHERE tag_id = 7 AND taggable_id = 37 AND taggable_type = 'Video'", "1", "Video"},
		{"SELECT COUNT(*) FROM tg WHERE tag_id = 7 AND taggable_id = 38", "0", "0"},
	} {
		if got := explainRows(c.q); got != c.rows {
			t.Errorf("EXPLAIN %s: rows %s, want %s", c.q, got, c.rows)
		}
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO tg VALUES (7, 99999, 'Post')"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM tg WHERE tag_id = 7 AND taggable_id = 37 AND taggable_type = 'Post'"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT COUNT(*) FROM tg WHERE tag_id = 7")
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for rows.Next() {
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if n != 200 {
		t.Errorf("in tx: COUNT = %d, want 200 (one added, one deleted)", n)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}
