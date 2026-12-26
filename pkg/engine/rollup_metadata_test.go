package engine

import (
	"strings"
	"testing"
)

// A WITH ROLLUP query's columns may be NULL (its super-aggregate rows hold
// NULL in the group columns), carry no table, and its ENUM/SET group
// columns are CHAR (VARCHAR under ORDER BY), as MySQL 8.4 sends them: the
// group columns went out NOT NULL with NULL values in them.
func TestRollupColumnMetadata(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE rlm (i INT NOT NULL, e ENUM('a','bbb') NOT NULL, v INT)",
		"INSERT INTO rlm VALUES (1, 'a', 1), (2, 'bbb', 2)")
	for _, c := range []struct{ sql, hints, notNull string }{
		{"SELECT i, e, i + 1, COUNT(*), 'k' FROM rlm GROUP BY i, e WITH ROLLUP", "INT|CHAR(3)|BIGINT|BIGINT|VARCHAR(1)", "00011"},
		{"SELECT e, COUNT(*) FROM rlm GROUP BY e WITH ROLLUP ORDER BY e", "VARCHAR(3)|BIGINT", "01"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		hints := strings.Join(rows.ColumnTypeHints(), "|")
		var flags strings.Builder
		for _, o := range rows.ColumnOrigins() {
			if o.OrgTable != "" {
				t.Errorf("%s: column of table %q", c.sql, o.OrgTable)
			}
			if o.NotNull {
				flags.WriteByte('1')
			} else {
				flags.WriteByte('0')
			}
		}
		_ = rows.Close()
		if hints != c.hints {
			t.Errorf("%s: hints %s, want %s", c.sql, hints, c.hints)
		}
		if flags.String() != c.notNull {
			t.Errorf("%s: NOT NULL flags %s, want %s", c.sql, flags.String(), c.notNull)
		}
	}
}

// INSERT returns a binary string unchanged when pos is past its bytes; a
// byte above 0x7F counted twice let INSERT(X'E2822C', 4, 3, 'z') append.
func TestInsertFunctionBinaryPosition(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	got := queryRowsText(t, db, ctx, "SELECT HEX(INSERT(X'E2822C', 4, 3, 'z')), HEX(INSERT(X'E2822C', 3, 3, 'z')), HEX(INSERT(X'E9', 2, 0, 'x')), INSERT('💡', 2, 0, 'x')")
	if want := "E2822C,E2827A,E9,💡x"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
