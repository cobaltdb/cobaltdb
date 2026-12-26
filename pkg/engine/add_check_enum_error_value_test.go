package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE ... ADD CHECK validates the declared checks of the stored
// rows, not the checks their types imply: an ENUM's error value ” stays,
// as MySQL 8.4 copies it.
func TestAddCheckKeepsEnumErrorValue(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ez (id INT PRIMARY KEY, c1 CHAR(4))",
		"INSERT INTO ez VALUES (1, '0'), (4, 'b')",
		"ALTER TABLE ez MODIFY c1 ENUM('a','b','10') NULL",
		"ALTER TABLE ez ADD CHECK (CHAR_LENGTH(c1) < 100)")
	if got, want := queryRowsText(t, db, ctx, "SELECT id, c1, c1 + 0 FROM ez ORDER BY id"), "1,,0 4,b,2"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE ez ADD CHECK (c1 <> '')"); err == nil || !strings.Contains(err.Error(), "ez_chk_2") {
		t.Fatalf("declared check: got %v", err)
	}
}
