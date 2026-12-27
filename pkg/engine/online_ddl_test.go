package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE's ALGORITHM and LOCK clauses are refused for actions InnoDB
// cannot run so (MySQL 8.4's 1845/1846 texts), and their values checked.
func TestOnlineDDLClauses(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE al (a INT NOT NULL PRIMARY KEY, c INT, d INT, v VARCHAR(10), e ENUM('a','b'), KEY c (c))",
		"INSERT INTO al VALUES (1, 1, 1, 'x', 'a')")
	for _, q := range []string{
		"ALTER TABLE al ADD COLUMN z INT, ALGORITHM=INSTANT",
		"ALTER TABLE al MODIFY e ENUM('a','b','c'), ALGORITHM=INSTANT",
		"ALTER TABLE al ADD INDEX (d), ALGORITHM=INPLACE, LOCK=NONE",
		"ALTER TABLE al MODIFY v VARCHAR(20), ALGORITHM=INPLACE",
		"ALTER TABLE al RENAME COLUMN d TO d2, ALGORITHM=INSTANT",
		"ALTER TABLE al ADD COLUMN y INT, ALGORITHM=COPY, LOCK=SHARED",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"ALTER TABLE al ADD INDEX (c, a), ALGORITHM=INSTANT":                      "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY/INPLACE.",
		"ALTER TABLE al MODIFY c BIGINT, ALGORITHM=INPLACE":                       "ALGORITHM=INPLACE is not supported. Reason: Cannot change column type INPLACE. Try ALGORITHM=COPY.",
		"ALTER TABLE al MODIFY c BIGINT, LOCK=NONE":                               "LOCK=NONE is not supported. Reason: Cannot change column type INPLACE. Try LOCK=SHARED.",
		"ALTER TABLE al MODIFY c BIGINT, ALGORITHM=INSTANT":                       "Reason: Need to rebuild the table to change column type.",
		"ALTER TABLE al DROP PRIMARY KEY, ALGORITHM=INSTANT":                      "Reason: Dropping a primary key is not allowed without also adding a new primary key.",
		"ALTER TABLE al ADD COLUMN x INT, ALGORITHM=COPY, LOCK=NONE":              "LOCK=NONE is not supported. Reason: COPY algorithm requires a lock. Try LOCK=SHARED.",
		"ALTER TABLE al RENAME TO al2, LOCK=NONE":                                 "LOCK=NONE/SHARED is not supported for this operation. Try LOCK=EXCLUSIVE.",
		"ALTER TABLE al ADD FULLTEXT (v), LOCK=NONE":                              "Reason: Fulltext index creation requires a lock. Try LOCK=SHARED.",
		"ALTER TABLE al ADD CONSTRAINT ck CHECK (c > 0), ALGORITHM=INSTANT":       "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY.",
		"ALTER TABLE al ADD FOREIGN KEY (d2) REFERENCES p(id), ALGORITHM=INSTANT": "Reason: Adding foreign keys needs foreign_key_checks=OFF.",
		"ALTER TABLE al ALGORITHM=BOGUS":                                          "Unknown ALGORITHM 'BOGUS'",
		"ALTER TABLE al LOCK=BOGUS":                                               "Unknown LOCK type 'BOGUS'",
		"ALTER TABLE al WITH VALIDATION":                                          "Incorrect usage of ALTER and WITH VALIDATION",
		"ALTER TABLE al DROP INDEX IF EXISTS c":                                   "IF",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
