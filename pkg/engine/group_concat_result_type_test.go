package engine

import (
	"strings"
	"testing"
)

// GROUP_CONCAT is typed by group_concat_max_len as MySQL 8.4 types it:
// VARCHAR(n) up to 512 characters, else a LONG_BLOB on the wire (a text
// or mediumtext CTAS column), binary when its value is.
func TestGroupConcatResultType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE gct (id INT PRIMARY KEY, h VARCHAR(5), b VARBINARY(5))")
	for _, c := range []struct {
		max, hints, ctas string
	}{
		{"100", "VARCHAR(100)|VARBINARY(100)", "varchar(100) varbinary(100)"},
		{"1024", "LONGTEXT(4096)|LONGBLOB(1024)", "text blob"},
		{"200000", "LONGTEXT(800000)|LONGBLOB(200000)", "mediumtext mediumblob"},
	} {
		execAll(t, db, ctx, "SET group_concat_max_len = "+c.max)
		rows, err := db.Query(ctx, "SELECT GROUP_CONCAT(h), GROUP_CONCAT(b) FROM gct")
		if err != nil {
			t.Fatal(err)
		}
		hints := strings.Join(rows.ColumnTypeHints(), "|")
		_ = rows.Close()
		if hints != c.hints {
			t.Errorf("max %s: hints %s, want %s", c.max, hints, c.hints)
		}
		execAll(t, db, ctx, "DROP TABLE IF EXISTS gcc", "CREATE TABLE gcc AS SELECT GROUP_CONCAT(h) a, GROUP_CONCAT(b) b FROM gct")
		got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'gcc' ORDER BY ORDINAL_POSITION")
		if got != c.ctas {
			t.Errorf("max %s: CTAS %q, want %q", c.max, got, c.ctas)
		}
	}
}
