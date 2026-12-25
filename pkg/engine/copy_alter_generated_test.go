package engine

import (
	"strings"
	"testing"
)

// Generated column changes make an ALTER TABLE MySQL 8.4's ALGORITHM=COPY
// for its foreign key column rules, and a DROP COLUMN that narrows a key
// to a foreign key's columns drops the key's generated index.
func TestCopyAlterGeneratedColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)")
	for _, c := range []struct {
		alter string
		copy  bool
	}{
		{"ADD COLUMN f INT AS (id * 2), RENAME COLUMN d TO x", true},
		{"ADD COLUMN f INT AS (id * 2), ADD COLUMN g INT, RENAME COLUMN d TO x", false},
		{"ADD COLUMN f INT AS (id * 2) STORED, ADD COLUMN g INT, RENAME COLUMN d TO x", true},
		{"MODIFY gs INT, RENAME COLUMN d TO x", true},
		{"DROP COLUMN gv, RENAME COLUMN d TO x", true},
		{"ADD COLUMN g INT, RENAME COLUMN d TO x", false},
		{"ADD COLUMN f INT AS (id * 2), ADD COLUMN g INT, RENAME COLUMN d TO x, ALTER COLUMN a SET INVISIBLE", false},
		{"ADD COLUMN f INT AS (id * 2), ADD COLUMN g INT, RENAME COLUMN d TO x, ALTER COLUMN a SET DEFAULT 4", false},
		{"ADD COLUMN f INT AS (id * 2), RENAME COLUMN d TO x, ALTER COLUMN a SET DEFAULT 4", true},
		{"ADD COLUMN f INT AS (id * 2), ADD COLUMN g INT, RENAME COLUMN d TO x, COMMENT 'c'", true},
	} {
		exec("DROP TABLE IF EXISTS t")
		exec("CREATE TABLE t (id INT PRIMARY KEY, a INT, d INT, gv INT AS (id + 1), gs INT AS (id + 2) STORED, FOREIGN KEY (d) REFERENCES p (u))")
		exec("INSERT INTO t (id, a) VALUES (1, 1)")
		_, err := db.Exec(ctx, "ALTER TABLE t "+c.alter)
		if got := err != nil && strings.Contains(err.Error(), "ALGORITHM=COPY is not supported"); got != c.copy {
			t.Errorf("%s: %v", c.alter, err)
		}
	}
	exec("CREATE TABLE n (id INT PRIMARY KEY, a INT, b INT, KEY k (a, b), CONSTRAINT fb FOREIGN KEY (b) REFERENCES p (u))")
	exec("ALTER TABLE n DROP COLUMN a")
	got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE n")
	if strings.Contains(got, "KEY `fb`") || !strings.Contains(got, "KEY `k` (`b`)") {
		t.Errorf("after DROP COLUMN: %s", got)
	}
}
