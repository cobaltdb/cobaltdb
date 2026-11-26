package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A derived table whose body is a WITH query (inlined as SELECT * FROM
// a derived table) types its columns like any derived table. The
// statement went untyped, so a COM_STMT_PREPARE probe, which reads no
// rows, declared COUNT(*) over it a VARCHAR, and Prisma returned Umami's
// paged session counts as strings.
func TestDerivedWithQueryResultTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE p (id INT PRIMARY KEY, price DECIMAL(10,2))"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT COUNT(*) AS num FROM (WITH s AS (SELECT id FROM p WHERE id > ?) SELECT * FROM s) t", "BIGINT"},
		{"SELECT x FROM (WITH s AS (SELECT price AS x FROM p) SELECT * FROM s) t", "DECIMAL(10,2)"},
		{"SELECT * FROM (SELECT * FROM (SELECT price FROM p) a) b", "DECIMAL(10,2)"},
	} {
		n := strings.Count(c.sql, "?")
		rows, err := db.PrepareColumns(ctx, c.sql, n)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		hints := rows.ColumnTypeHints()
		if len(hints) != 1 || hints[0] != c.want {
			t.Errorf("%s: prepare hints %v, want [%s]", c.sql, hints, c.want)
		}
	}
}
