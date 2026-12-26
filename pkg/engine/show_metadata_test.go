package engine

import (
	"strings"
	"testing"
)

// SHOW results carry MySQL 8.4's column metadata: SHOW INDEX sent
// Seq_in_index as a nullable BIGINT (an INT UNSIGNED NOT NULL in MySQL),
// SHOW CREATE TABLE and SHOW DATABASES nullable columns, SHOW FULL
// COLUMNS its Comment as a VARCHAR (a TEXT) and SHOW PROCESSLIST untyped
// text.
func TestShowColumnMetadata(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE smt (id INT PRIMARY KEY, s VARCHAR(10), KEY ks (s))")
	for _, c := range []struct{ sql, hints, notNull string }{
		{"SHOW INDEX FROM smt", "VARCHAR(64)|INT|VARCHAR(64)|INT UNSIGNED|VARCHAR(64)|VARCHAR(1)|BIGINT|BIGINT|NULL|VARCHAR(3)|VARCHAR(11)|VARCHAR(8)|VARCHAR(2048)|VARCHAR(3)|DECLTEXT", "110100000111110"},
		{"SHOW CREATE TABLE smt", "VARCHAR(64)|VARCHAR(1024)", "11"},
		{"SHOW DATABASES", "VARCHAR(64)", "1"},
		{"SHOW PROCESSLIST", "BIGINT|VARCHAR(32)|VARCHAR(255)|VARCHAR(64)|VARCHAR(16)|INT|VARCHAR(30)|VARCHAR(100)", "11101100"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		hints := strings.Join(rows.ColumnTypeHints(), "|")
		var flags strings.Builder
		for _, o := range rows.ColumnOrigins() {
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
	rows, err := db.Query(ctx, "SHOW FULL COLUMNS FROM smt")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	_ = rows.Close()
	if got := hints[len(hints)-1]; got != "DECLTEXT" && got != "TEXT" {
		t.Errorf("SHOW FULL COLUMNS Comment hint %q, want TEXT", got)
	}
}
