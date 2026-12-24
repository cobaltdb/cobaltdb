package engine

import (
	"strings"
	"testing"
)

// A UNIQUE key defined before the PRIMARY KEY that makes its column NOT
// NULL is listed with the keys over nullable columns until the table's
// next ALTER TABLE, as MySQL 8.4 orders them.
func TestUniqueKeyBeforePrimaryKeyOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	keys := func(table string) string {
		t.Helper()
		got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE "+table)
		var out []string
		for _, line := range strings.Split(got, "\n") {
			if f := strings.Fields(line); len(f) > 2 && f[0] == "UNIQUE" {
				out = append(out, f[2])
			}
		}
		return strings.Join(out, " ")
	}
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE kk (a INT, b INT, UNIQUE KEY ub (b), UNIQUE KEY ua (a), PRIMARY KEY (a))")
	if got := keys("kk"); got != "`ub` `ua`" {
		t.Errorf("after CREATE TABLE: %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO kk VALUES (1, 1), (2, 1)"); err == nil || !strings.Contains(err.Error(), " ub") {
		t.Errorf("duplicate error: %v", err)
	}
	exec("ALTER TABLE kk COMMENT 'x'")
	if got := keys("kk"); got != "`ua` `ub`" {
		t.Errorf("after ALTER TABLE: %s", got)
	}
	exec("CREATE TABLE k2 (a INT, b INT, UNIQUE KEY ub (b), UNIQUE KEY ua (a))")
	exec("ALTER TABLE k2 ADD PRIMARY KEY (a)")
	if got := keys("k2"); got != "`ub` `ua`" {
		t.Errorf("after ADD PRIMARY KEY: %s", got)
	}
	exec("CREATE INDEX kz ON k2 (b)")
	if got := keys("k2"); got != "`ua` `ub`" {
		t.Errorf("after CREATE INDEX: %s", got)
	}
	exec("CREATE TABLE k3 (a INT, b INT, UNIQUE KEY ub (b), UNIQUE KEY ua (a))")
	exec("ALTER TABLE k3 MODIFY a INT NOT NULL, ADD PRIMARY KEY (a)")
	if got := keys("k3"); got != "`ua` `ub`" {
		t.Errorf("MODIFY NOT NULL with ADD PRIMARY KEY: %s", got)
	}
}
