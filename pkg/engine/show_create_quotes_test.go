package engine

import (
	"strings"
	"testing"
)

// SHOW CREATE quotes identifiers as MySQL does under ANSI_QUOTES and
// sql_quote_show_create = 0, leaving strings, CHECK constraints and
// routine bodies alone.
func TestShowCreateQuoting(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE q1 (`order` INT, `my col` INT, `1abc` INT, `123` INT, `a\"b` INT, x1 INT COMMENT 'it''s `q`', b INT AS (x1 + 1), CHECK (`x1` > 0), KEY kk (`order`))",
		"CREATE PROCEDURE qp(`x` INT) SELECT `x`",
		"CREATE TRIGGER qt BEFORE INSERT ON q1 FOR EACH ROW SET NEW.`x1` = 1")
	text := func(q string, col int) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("%s: no row", q)
		}
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		return vals[col].(string)
	}
	execAll(t, db, ctx, "SET sql_mode = 'ANSI_QUOTES'")
	if got := text("SHOW CREATE TABLE q1", 1); !strings.Contains(got, `CREATE TABLE "q1" (`) || !strings.Contains(got, `"a""b" int`) ||
		!strings.Contains(got, "COMMENT 'it''s `q`'") || !strings.Contains(got, "AS ((`x1` + 1))") || !strings.Contains(got, "CHECK ((`x1` > 0))") {
		t.Errorf("ANSI_QUOTES table:\n%s", got)
	}
	if got := text("SHOW CREATE TRIGGER qt", 2); !strings.HasPrefix(got, `CREATE DEFINER="root"@"localhost" TRIGGER "qt" BEFORE INSERT ON "q1"`) || !strings.Contains(got, "NEW.`x1`") {
		t.Errorf("ANSI_QUOTES trigger: %s", got)
	}
	if got := text("SHOW CREATE PROCEDURE qp", 2); !strings.HasPrefix(got, "CREATE DEFINER=`root`@`localhost` PROCEDURE `qp`(`x` INT)") {
		t.Errorf("a routine keeps its own sql_mode's quotes: %s", got)
	}
	execAll(t, db, ctx, "SET sql_mode = ''", "SET sql_quote_show_create = 0")
	if got := text("SHOW CREATE TABLE q1", 1); !strings.Contains(got, "CREATE TABLE q1 (") || !strings.Contains(got, "`order` int") ||
		!strings.Contains(got, "`my col` int") || !strings.Contains(got, "  1abc int") || !strings.Contains(got, "`123` int") ||
		!strings.Contains(got, "KEY kk (`order`)") || !strings.Contains(got, "AS ((x1 + 1))") || !strings.Contains(got, "CHECK ((`x1` > 0))") {
		t.Errorf("sql_quote_show_create = 0 table:\n%s", got)
	}
	if got := text("SHOW CREATE PROCEDURE qp", 2); !strings.HasPrefix(got, "CREATE DEFINER=root@localhost PROCEDURE qp(`x` INT)") {
		t.Errorf("sql_quote_show_create = 0 routine: %s", got)
	}
}
