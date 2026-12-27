package engine

import (
	"strings"
	"testing"
)

// A table that has a primary key refuses another one, its own key too
// (MySQL's 1068): ADD PRIMARY KEY (id) and MODIFY id ... PRIMARY KEY of a
// table keyed by id were silent no-ops.
func TestAddingExistingPrimaryKeyIsRefused(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE apk (id INT PRIMARY KEY, a INT)", "CREATE TABLE apk2 (id INT NOT NULL, a INT)")
	for _, q := range []string{
		"ALTER TABLE apk ADD PRIMARY KEY (id)",
		"ALTER TABLE apk ADD CONSTRAINT PRIMARY KEY (ID)",
		"ALTER TABLE apk MODIFY id INT PRIMARY KEY",
		"ALTER TABLE apk CHANGE id id INT PRIMARY KEY",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "multiple primary key defined") {
			t.Errorf("%s: got %v, want 1068", q, err)
		}
	}
	execAll(t, db, ctx,
		"ALTER TABLE apk DROP PRIMARY KEY, ADD PRIMARY KEY (id)",
		"ALTER TABLE apk2 ADD PRIMARY KEY (id), MODIFY id INT NOT NULL AUTO_INCREMENT")
	check := func(q, want string) {
		t.Helper()
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
	check("SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE CONSTRAINT_NAME = 'PRIMARY' AND TABLE_NAME LIKE 'apk%' ORDER BY 1",
		"apk,id apk2,id")
}
