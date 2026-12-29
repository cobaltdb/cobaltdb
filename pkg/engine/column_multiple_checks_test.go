package engine

import (
	"strings"
	"testing"
)

// A column may declare several CHECKs; MySQL keeps each as a table check
// numbered in definition order. The second replaced the first in CREATE
// TABLE, and ALTER TABLE ADD/MODIFY/CHANGE also dropped a NOT ENFORCED
// one. Expected texts are MySQL 8.4's SHOW CREATE TABLE.
func TestColumnKeepsEveryCheck(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ck (a INT CHECK (a > 0) NOT ENFORCED CHECK (a < 9) CONSTRAINT z CHECK (a <> 5), b INT CHECK (b > 1))")
	createText := func(table string) string {
		t.Helper()
		got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE "+table)
		return got[strings.Index(got, "CONSTRAINT"):strings.Index(got, ") ENGINE")]
	}
	if got, want := createText("ck"), "CONSTRAINT `ck_chk_1` CHECK ((`a` > 0)) /*!80016 NOT ENFORCED */,\n  CONSTRAINT `ck_chk_2` CHECK ((`a` < 9)),\n  CONSTRAINT `ck_chk_3` CHECK ((`b` > 1)),\n  CONSTRAINT `z` CHECK ((`a` <> 5))\n"; got != want {
		t.Errorf("CREATE TABLE checks:\n got %q\nwant %q", got, want)
	}
	for _, row := range []string{"(10, 2)", "(5, 2)", "(1, 0)"} {
		if _, err := db.Exec(ctx, "INSERT INTO ck VALUES "+row); err == nil {
			t.Errorf("INSERT %s passed the checks", row)
		}
	}
	execAll(t, db, ctx, "INSERT INTO ck VALUES (-1, 2)") // the NOT ENFORCED check is not checked

	execAll(t, db, ctx, "CREATE TABLE ck2 (a INT)",
		"ALTER TABLE ck2 ADD COLUMN b INT CHECK (b > 0) NOT ENFORCED CHECK (b < 9)",
		"ALTER TABLE ck2 MODIFY a INT CONSTRAINT x CHECK (a > 0) CONSTRAINT y CHECK (a < 9)")
	if got, want := createText("ck2"), "CONSTRAINT `ck2_chk_1` CHECK ((`b` > 0)) /*!80016 NOT ENFORCED */,\n  CONSTRAINT `ck2_chk_2` CHECK ((`b` < 9)),\n  CONSTRAINT `x` CHECK ((`a` > 0)),\n  CONSTRAINT `y` CHECK ((`a` < 9))\n"; got != want {
		t.Errorf("ALTER TABLE checks:\n got %q\nwant %q", got, want)
	}
}
