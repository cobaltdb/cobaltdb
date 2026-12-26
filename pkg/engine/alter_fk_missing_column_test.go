package engine

import (
	"strings"
	"testing"
)

// An ALTER TABLE adding a foreign key over a column the table will not
// have is MySQL's 1072, which it finds with the other keys' columns before
// a CHECK of the same statement names the column (1054).
func TestAlterForeignKeyMissingColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE afp (id INT PRIMARY KEY)",
		"CREATE TABLE afc (id INT PRIMARY KEY, d INT)")
	for _, q := range []string{
		"ALTER TABLE afc ADD CHECK (zz > 0), ADD FOREIGN KEY (zz) REFERENCES afp (id)",
		"ALTER TABLE afc DROP COLUMN d, ADD CHECK (d > -5), ADD CONSTRAINT f1 FOREIGN KEY (d) REFERENCES afp (id)",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "Key column") {
			t.Errorf("%s: %v, want 1072", q, err)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE afc ADD COLUMN zz INT, ADD FOREIGN KEY (zz) REFERENCES afp (id)")

	// A missing referenced table is 1824 before a MODIFY copies a row it
	// cannot convert (1366).
	execAll(t, db, ctx, "CREATE TABLE afm (id INT PRIMARY KEY, a INT, c VARCHAR(10))", "INSERT INTO afm VALUES (1, 1, 'v0')")
	_, err := db.Exec(ctx, "ALTER TABLE afm MODIFY c INT, ADD FOREIGN KEY (a) REFERENCES afnone (id)")
	if err == nil || !strings.Contains(err.Error(), "Failed to open the referenced table 'afnone'") {
		t.Errorf("missing parent: %v, want 1824", err)
	}
}
