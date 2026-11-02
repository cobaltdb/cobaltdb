package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Bulk INSERTs with inline values were kept in the statement cache (up to
// 1000 of them, text and AST): about 600 MB after a sysbench data load.
func TestLongStatementsAreNotCached(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE b (id INTEGER PRIMARY KEY, c TEXT)"); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	sb.WriteString("INSERT INTO b VALUES ")
	for i := 1; i <= 1000; i++ {
		if i > 1 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d, '%s')", i, strings.Repeat("x", 40))
	}
	long := sb.String()
	if len(long) <= maxCachedStatementBytes {
		t.Fatalf("statement of %d bytes is not long", len(long))
	}
	if _, err := db.Exec(ctx, long); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE b SET c = 'y' WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	db.stmtMu.RLock()
	_, longCached := db.stmtCache[long]
	_, shortCached := db.stmtCache["UPDATE b SET c = 'y' WHERE id = 1"]
	db.stmtMu.RUnlock()
	if longCached {
		t.Error("a bulk INSERT was kept in the statement cache")
	}
	if !shortCached {
		t.Error("a short statement was not cached")
	}
	if got := queryOne(t, db, ctx, "SELECT COUNT(*) FROM b"); got != "1000" {
		t.Fatalf("count %s", got)
	}
}
