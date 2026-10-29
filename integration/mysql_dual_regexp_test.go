package integration

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// FROM DUAL (MySQL's table-less FROM, used by the conditional-insert idiom
// INSERT ... SELECT ... FROM DUAL WHERE NOT EXISTS) failed with "table
// 'DUAL' not found"; REGEXP_SUBSTR and REGEXP_INSTR were unknown functions;
// SET @v := expr did not lex.
func TestMySQLDualRegexpAndSetAssign(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE o (id INTEGER PRIMARY KEY, c INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO o SELECT 3, 3 FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM o WHERE id = 3)`)
	mustExec(t, db, ctx, `INSERT INTO o SELECT 3, 4 FROM dual WHERE NOT EXISTS (SELECT 1 FROM o WHERE id = 3)`)

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"conditional insert", `SELECT * FROM o`, "3|3"},
		{"dual", `SELECT 1 + 1 FROM DUAL`, "2"},
		{"dual where", `SELECT 1 FROM DUAL WHERE 1 = 0`, ""},
		{"regexp_substr", `SELECT REGEXP_SUBSTR('abc def ghi', '[a-z]+', 1, 2), REGEXP_SUBSTR('abc', 'x'), REGEXP_SUBSTR(NULL, 'a'), REGEXP_SUBSTR('ABC', 'b', 1, 1, 'i')`, "def|NULL|NULL|B"},
		{"regexp_instr", `SELECT REGEXP_INSTR('dog cat dog', 'dog'), REGEXP_INSTR('dog cat dog', 'dog', 2), REGEXP_INSTR('dog cat dog', 'dog', 1, 2, 1), REGEXP_INSTR('çay çay', 'ay', 3), REGEXP_INSTR('a', 'b')`, "1|9|12|6|0"},
		{"regexp bad position", `SELECT REGEXP_INSTR('abc', 'a', 9)`, "ERR:index out of bounds in regular expression search"},
		{"assign in select", `SELECT @x := 5`, "ERR:parse error: unexpected token after statement: :="},
	})

	sctx := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, sctx, `SET @n := (SELECT COUNT(*) FROM o) + 1`)
	if got := rowsToStr(t, db, sctx, `SELECT @n`); got != "2" {
		t.Errorf("SET @n := ...: @n = %s, want 2", got)
	}
}
