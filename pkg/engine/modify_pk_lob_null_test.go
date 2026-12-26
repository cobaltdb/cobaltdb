package engine

import (
	"strings"
	"testing"
)

// MODIFY of a primary key column to a TEXT/BLOB (1170) or JSON (3152)
// type reports the key's error before the column's NULL (1171), as
// MySQL 8.4 does.
func TestModifyPrimaryKeyColumnToLOBNullOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE pk9 (id INT, c0 DOUBLE, PRIMARY KEY (id, c0))")
	for q, want := range map[string]string{
		"ALTER TABLE pk9 MODIFY c0 TEXT NULL": "BLOB/TEXT column 'c0' used in key specification without a key length",
		"ALTER TABLE pk9 MODIFY c0 BLOB NULL": "BLOB/TEXT column 'c0' used in key specification without a key length",
		"ALTER TABLE pk9 MODIFY c0 JSON NULL": "JSON column 'c0' supports indexing only",
		"ALTER TABLE pk9 MODIFY c0 INT NULL":  "All parts of a PRIMARY KEY must be NOT NULL",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", q, err, want)
		}
	}
}
