package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestIntegerSetOperationTypes pins MySQL 8.4's types of a set operation
// over integers: the larger integer type, an integer literal counting as
// BIGINT (SMALLINT with INT is int, INT with 2 bigint), so AVG over such
// a derived column is a DECIMAL with scale 4 (1.6667). The column was
// untyped (CREATE TABLE ... SELECT made it text, AVG a double).
func TestIntegerSetOperationTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (x INT, s SMALLINT, b BIGINT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 2, 3), (2, 2, 2)")
	mustExec(t, db, ctx, "CREATE TABLE z1 AS SELECT x FROM t UNION ALL SELECT 2")
	mustExec(t, db, ctx, "CREATE TABLE z2 AS SELECT s FROM t UNION ALL SELECT x FROM t")
	mustExec(t, db, ctx, "CREATE TABLE z3 AS SELECT x FROM t UNION SELECT b FROM t")
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME IN ('z1', 'z2', 'z3') ORDER BY TABLE_NAME"); got != "z1|bigint;z2|int;z3|bigint" {
		t.Errorf("CTAS types = %q", got)
	}
	for _, q := range []string{
		"SELECT AVG(x) FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 2) u",
		"SELECT AVG(x) FROM (SELECT x FROM t UNION ALL SELECT 2) u",
		"SELECT AVG(x) FROM (SELECT 1 AS x) u",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		if len(hints) != 1 || !strings.HasPrefix(hints[0], "DECIMAL") || !strings.HasSuffix(hints[0], ",4)") {
			t.Errorf("%s: hints = %v, want DECIMAL(..,4)", q, hints)
		}
	}
}
