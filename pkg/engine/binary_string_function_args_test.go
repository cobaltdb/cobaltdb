package engine

import (
	"strings"
	"testing"
)

// A string function is binary as MySQL 8.4 decides it: LPAD, RPAD,
// REPLACE, INSERT, SUBSTRING_INDEX and TRIM by the string they change
// (the other strings are converted to it), CONCAT, ELT and MAKE_SET by
// any value argument, and every one of only NULL arguments (NULL has the
// binary character set), also nested: MID(REVERSE(NULL), 1).
func TestBinaryStringFunctionArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE bs (a VARCHAR(5), v VARBINARY(5))", "INSERT INTO bs VALUES ('ab', 'cd')")
	rows, err := db.Query(ctx, "SELECT LPAD(a, 4, v), RPAD(v, 4, a), REPLACE(a, 'a', v), INSERT(a, 1, 1, v), TRIM(a FROM v), "+
		"TRIM(v FROM a), ELT(1, a, v), CONCAT(NULL), UPPER(NULL), MID(REVERSE(NULL), 1), SUBSTRING_INDEX(v, a, 1) FROM bs")
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, h := range rows.ColumnTypeHints() {
		switch {
		case strings.HasPrefix(h, "VARBINARY"), strings.HasSuffix(h, "BLOB"):
			kinds = append(kinds, "bin")
		default:
			kinds = append(kinds, "text")
		}
	}
	_ = rows.Close()
	if got, want := strings.Join(kinds, " "), "text bin text text bin text bin bin bin bin bin"; got != want {
		t.Errorf("result kinds\n got  %s\n want %s", got, want)
	}
}
