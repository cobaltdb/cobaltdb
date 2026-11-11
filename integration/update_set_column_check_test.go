package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpdateSetValuesAreChecked pins MySQL's prepare-time checks of an
// UPDATE's SET values: an unknown or wrongly qualified column is 1054 in
// 'field list' (after the WHERE's own check), an aggregate 1111 and a
// window function 3593, even when no row matches. Such a SET used to
// succeed whenever the WHERE ruled every row out.
func TestUpdateSetValuesAreChecked(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t (a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 2)")
	for _, c := range []struct{ sql, want string }{
		{"UPDATE t SET a = c + 1 WHERE a = 1 AND a = 2", "Unknown column 'c' in 'field list'"},
		{"UPDATE t SET a = c + 1 WHERE d = 1", "Unknown column 'd' in 'where clause'"},
		{"UPDATE t SET a = t2.a WHERE a = 5", "Unknown column 't2.a' in 'field list'"},
		{"UPDATE t x SET a = t.a WHERE a = 5", "Unknown column 't.a' in 'field list'"},
		{"UPDATE t SET a = 1 ORDER BY c", "Unknown column 'c' in 'order clause'"},
		{"UPDATE t SET a = c ORDER BY c", "Unknown column 'c' in 'field list'"},
		{"UPDATE t SET a = COUNT(*) WHERE a = 5", "Invalid use of group function"},
		{"UPDATE t SET a = ROW_NUMBER() OVER () WHERE a = 5", "window function 'row_number'"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	for _, s := range []string{
		"UPDATE t SET a = t.a + b WHERE a = 1",
		"UPDATE t x SET a = x.b WHERE x.a = 3",
		"SET @v = 0",
		"UPDATE t SET b = (@v := @v + 1)",
		"UPDATE t SET a = (SELECT 7)",
		"UPDATE t SET a = DEFAULT",
	} {
		mustExec(t, db, ctx, s)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a, b FROM t"); got != "NULL|1" {
		t.Fatalf("t = %s, want NULL|1", got)
	}
}
