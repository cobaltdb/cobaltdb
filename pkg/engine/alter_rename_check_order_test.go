package engine

import (
	"strings"
	"testing"
)

// Renaming a column a kept CHECK reads is 3959 before the statement's
// other actions fail (MySQL 8.4 finds it first), unless the statement
// drops the check; a DROP CHECK of a missing name still comes first.
func TestAlterRenameCheckOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"ALTER TABLE rco RENAME COLUMN b TO y, MODIFY b INT":    "uses column 'b'",
		"ALTER TABLE rco RENAME COLUMN b TO y, DROP INDEX nope": "uses column 'b'",
		"ALTER TABLE rco RENAME COLUMN b TO a":                  "uses column 'b'",
		"ALTER TABLE rco CHANGE b y INT, DROP COLUMN zz":        "uses column 'b'",
		"ALTER TABLE rco RENAME COLUMN b TO y, DROP CHECK rck1": "'rck2' uses column 'b'",
		"ALTER TABLE rco RENAME COLUMN b TO y, DROP CHECK nope": "not found",
		"ALTER TABLE rco CHANGE b b BIGINT, DROP INDEX nope":    "Can't DROP 'nope'",
		"ALTER TABLE rco RENAME COLUMN b TO y, DROP COLUMN b":   "Unknown column 'b'",
	} {
		execAll(t, db, ctx, "DROP TABLE IF EXISTS rco",
			"CREATE TABLE rco (id INT PRIMARY KEY, a INT, b INT, CONSTRAINT rck1 CHECK (b <> 7), CONSTRAINT rck2 CHECK (b > -100))")
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE rco RENAME COLUMN b TO y, DROP CHECK rck1, DROP CHECK rck2")
}
