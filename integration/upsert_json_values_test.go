package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpsertJSONValuesAndUnusedRowAlias pins two ON DUPLICATE KEY UPDATE
// details of MySQL 8.4: VALUES(j) and new.j of a JSON column are JSON
// values (JSON_OBJECT embeds the document, where it embedded a string),
// and a row alias without ON DUPLICATE KEY UPDATE is accepted unused
// (it was a parse error).
func TestUpsertJSONValuesAndUnusedRowAlias(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, j JSON)",
		"INSERT INTO t VALUES (1, '[1]') ON DUPLICATE KEY UPDATE j = JSON_OBJECT('a', VALUES(j))",
		"INSERT INTO t VALUES (1, '[1,2]') ON DUPLICATE KEY UPDATE j = JSON_OBJECT('ab', VALUES(j))",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"values", "SELECT id, j FROM t ORDER BY id", `1|{"ab": [1, 2]}`},
	})
	for _, s := range []string{
		"INSERT INTO t VALUES (2, '[3]') AS n",
		"INSERT INTO t VALUES (2, '{\"x\": 1}') AS n ON DUPLICATE KEY UPDATE j = JSON_ARRAY(n.j)",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"alias", "SELECT id, j FROM t ORDER BY id", `1|{"ab": [1, 2]};2|[{"x": 1}]`},
	})
}
