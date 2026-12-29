package engine

import (
	"strings"
	"testing"
)

// RENAME INDEX and ALTER INDEX of a missing key are MySQL's 1176 before
// the statement copies rows (1366) or names its added keys (1061), and
// after a DROP INDEX of a missing key (1091), as MySQL 8.4 reports them.
func TestAlterMissingKeyErrorOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ak (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), KEY ka (a), KEY kb (b))",
		"INSERT INTO ak VALUES (1, 1, 1, 'x')")
	for _, tc := range []struct{ q, want string }{
		{"ALTER TABLE ak CHANGE c c INT, ALTER INDEX kx INVISIBLE", "Key 'kx' doesn't exist in table 'ak'"},
		{"ALTER TABLE ak ADD KEY (a), RENAME INDEX a_3 TO a", "Key 'a_3' doesn't exist in table 'ak'"},
		{"ALTER TABLE ak ALTER INDEX kz INVISIBLE, RENAME INDEX kx TO ky", "Key 'kx' doesn't exist"},
		{"ALTER TABLE ak RENAME INDEX ka TO kq, ALTER INDEX ka INVISIBLE", "Key 'ka' doesn't exist"},
		{"ALTER TABLE ak DROP INDEX ka, RENAME INDEX ka TO kq", "Key 'ka' doesn't exist"},
		{"ALTER TABLE ak DROP INDEX nope, ALTER INDEX kx INVISIBLE", "Can't DROP 'nope'"},
		{"ALTER TABLE ak MODIFY zz INT, ALTER INDEX kx INVISIBLE", "Unknown column 'zz'"},
		{"ALTER TABLE ak RENAME INDEX z TO kb", "Key 'z' doesn't exist in table 'ak'"},
		{"ALTER TABLE ak RENAME INDEX kb TO kb, RENAME INDEX ka TO kb", "Duplicate key name 'kb'"},
		{"ALTER TABLE ak RENAME INDEX kb TO kb3, DROP COLUMN b", "Key 'kb' doesn't exist in table 'ak'"},
	} {
		if _, err := db.Exec(ctx, tc.q); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %s", tc.q, err, tc.want)
		}
	}
	// ALTER INDEX names the keys before the statement's renames.
	if _, err := db.Exec(ctx, "ALTER TABLE ak RENAME INDEX ka TO kb2, RENAME INDEX kb TO ka, ALTER INDEX kb2 INVISIBLE"); err == nil || !strings.Contains(err.Error(), "Key 'kb2' doesn't exist") {
		t.Errorf("rename then ALTER INDEX: got %v", err)
	}
	for _, q := range []string{
		"ALTER TABLE ak RENAME INDEX ka TO kq, ALTER INDEX kq INVISIBLE",
		"ALTER TABLE ak RENAME INDEX ka TO kq, ALTER INDEX ka INVISIBLE",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "doesn't exist") {
			t.Errorf("%s: got %v", q, err)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE ak RENAME INDEX ka TO kq, ALTER INDEX kb INVISIBLE",
		"ALTER TABLE ak RENAME INDEX kq TO kb2, RENAME INDEX kb TO kq")
}
