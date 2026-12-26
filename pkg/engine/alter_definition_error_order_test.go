package engine

import (
	"strings"
	"testing"
)

// An ALTER TABLE's definition errors come in MySQL 8.4's order, before
// any row is copied: the column actions' 1054, the drop list's 1091 (DROP
// COLUMN and DROP INDEX in statement order), 1176, the new column list's
// 1060, then each added key's 1061 or 1072.
func TestAlterDefinitionErrorOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ak (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), KEY ka (a))",
		"INSERT INTO ak VALUES (1, 1, 1, 'x')")
	for _, tc := range []struct{ q, want string }{
		{"DROP COLUMN zz, MODIFY yy INT", "Unknown column 'yy'"},
		{"DROP COLUMN zz, RENAME COLUMN yy TO q", "Unknown column 'yy'"},
		{"DROP COLUMN zz, DROP INDEX nope", "Can't DROP 'zz'"},
		{"DROP INDEX nope, DROP COLUMN zz", "Can't DROP 'nope'"},
		{"DROP COLUMN zz, ALTER INDEX kx INVISIBLE", "Can't DROP 'zz'"},
		{"ADD COLUMN a INT, ALTER INDEX kx INVISIBLE", "Key 'kx' doesn't exist"},
		{"ADD COLUMN a INT, MODIFY c INT", "Duplicate column name 'a'"},
		{"ADD KEY (yy), ADD COLUMN a INT", "Duplicate column name 'a'"},
		{"CHANGE b a INT, MODIFY c INT", "Duplicate column name 'a'"},
		{"ADD KEY ka (b), MODIFY c INT", "Duplicate key name 'ka'"},
		{"ADD KEY (yy), MODIFY c INT", "Key column 'yy' doesn't exist"},
		{"ADD KEY ka (b), ADD KEY (yy)", "Duplicate key name 'ka'"},
		{"ADD UNIQUE (a), ADD UNIQUE (yy)", "Key column 'yy' doesn't exist"},
		{"RENAME COLUMN b TO q, ADD KEY (b)", "Key column 'b' doesn't exist"},
		{"DROP COLUMN b, ADD KEY (b)", "Key column 'b' doesn't exist"},
		{"ADD KEY kb (c), RENAME INDEX ka TO kc, RENAME INDEX kq TO kc", "Key 'kq' doesn't exist"},
		{"ADD KEY kb (c), RENAME INDEX ka TO kb", "Duplicate key name 'kb'"},
	} {
		if _, err := db.Exec(ctx, "ALTER TABLE ak "+tc.q); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %s", tc.q, err, tc.want)
		}
	}
	execAll(t, db, ctx,
		"ALTER TABLE ak ADD COLUMN q INT, ADD KEY (q)",
		"ALTER TABLE ak CHANGE a b2 INT, CHANGE b a INT",
		"ALTER TABLE ak DROP INDEX ka, ADD KEY ka (c)",
		"ALTER TABLE ak DROP COLUMN q, ADD COLUMN q INT")
}
