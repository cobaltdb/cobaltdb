package engine

import (
	"strings"
	"testing"
)

// An ALTER TABLE's definition errors come in MySQL 8.4's order, before
// any row is copied: a missing check's 3821, MODIFY/CHANGE and AFTER's
// 1054 in statement order, ALTER/RENAME COLUMN's 1054, the drop list's
// 1091 (DROP COLUMN, DROP INDEX and DROP FOREIGN KEY in statement order),
// 1176, the new column list's 1060, then each added key's 1061 or 1072.
func TestAlterDefinitionErrorOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ak (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), KEY ka (a), CONSTRAINT ck CHECK (id > 0))",
		"INSERT INTO ak VALUES (1, 1, 1, 'x')")
	for _, tc := range []struct{ q, want string }{
		{"DROP COLUMN zz, MODIFY yy INT", "Unknown column 'yy'"},
		{"CHANGE c x INT AFTER c, DROP FOREIGN KEY nofk", "Unknown column 'c'"},
		{"DROP FOREIGN KEY nofk, CHANGE c x INT AFTER c", "Unknown column 'c'"},
		{"MODIFY zz INT, DROP CHECK nock", "Check constraint 'nock' is not found"},
		{"DROP COLUMN zz, ALTER CHECK nock ENFORCED", "Check constraint 'nock' is not found"},
		{"ALTER CHECK ck NOT ENFORCED, DROP CHECK ck", "Check constraint 'ck' is not found"},
		{"DROP FOREIGN KEY nofk, MODIFY zz INT", "Unknown column 'zz'"},
		{"DROP FOREIGN KEY nofk, DROP COLUMN zz", "Can't DROP 'nofk'"},
		{"DROP INDEX nok, DROP FOREIGN KEY nofk", "Can't DROP 'nok'"},
		{"DROP FOREIGN KEY nofk, ADD COLUMN a INT", "Can't DROP 'nofk'"},
		{"ADD COLUMN e INT AFTER yy, MODIFY zz INT", "Unknown column 'yy'"},
		{"MODIFY zz INT, ADD COLUMN e INT AFTER yy", "Unknown column 'zz'"},
		{"ALTER COLUMN zz SET DEFAULT 1, ADD COLUMN e INT AFTER yy", "Unknown column 'yy'"},
		{"ALTER COLUMN a SET DEFAULT 1, MODIFY a INT AFTER zz", "Unknown column 'zz'"},
		{"ADD COLUMN e INT AFTER f, ADD COLUMN f INT", "Unknown column 'f'"},
		{"DROP COLUMN b, ADD COLUMN e INT AFTER b", "Unknown column 'b'"},
		{"MODIFY a INT AFTER e, ADD e INT", "Unknown column 'e'"},
		{"ADD e INT AFTER c, RENAME COLUMN c TO x", "Unknown column 'c'"},
		{"MODIFY a INT AFTER a", "Unknown column 'a'"},
		{"ALTER COLUMN zz DROP DEFAULT, RENAME COLUMN qq TO y, MODIFY ww INT", "Unknown column 'ww'"},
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
