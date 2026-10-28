package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLLimitSyntax: LIMIT offset, count and single-table
// UPDATE/DELETE ... ORDER BY ... LIMIT n were parse errors. They run on a
// disk database (implicit transactions) and inside an explicit one.
func TestMySQLLimitSyntax(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Open(filepath.Join(t.TempDir(), "limit.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,1,50)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limit offset, count", `SELECT id FROM t ORDER BY id LIMIT 1, 2`, "2;3"},
	})
	rows, err := db.Query(ctx, `SELECT id FROM t ORDER BY id LIMIT ?, ?`, 3, 5)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	_ = rows.Close()
	if got := strings.Join(ids, ";"); got != "4;5" {
		t.Errorf("LIMIT ?, ? = %s, want 4;5", got)
	}

	mustExec(t, db, ctx, `UPDATE t SET v = 0 WHERE g = 1 ORDER BY v DESC LIMIT 2`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"update order limit", `SELECT id, v FROM t ORDER BY id`, "1|10;2|0;3|30;4|40;5|0"},
	})
	mustExec(t, db, ctx, `BEGIN`)
	mustExec(t, db, ctx, `DELETE FROM t ORDER BY v, id LIMIT 2`)
	mustExec(t, db, ctx, `COMMIT`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"delete order limit", `SELECT id FROM t ORDER BY id`, "1;3;4"},
	})
	if _, err := db.Exec(ctx, `UPDATE t SET v = v + 1 WHERE g = ? LIMIT ?`, 2, 1); err != nil {
		t.Fatal(err)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limit placeholder", `SELECT SUM(v) FROM t WHERE g = 2`, "71"},
	})
}
