package integration

import (
	"strings"
	"testing"
)

// A column declared NULL cannot be part of the primary key: MySQL 8.4
// refuses it with 1171 in CREATE TABLE and in ALTER TABLE ADD, MODIFY and
// CHANGE. The engine accepted it and silently kept the column NOT NULL.
func TestPrimaryKeyColumnDeclaredNull(t *testing.T) {
	db, ctx := p2db(t)
	mustExec := func(sql string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	mustExec("CREATE TABLE pk2 (id INT, c INT, PRIMARY KEY (id, c))")
	mustExec("CREATE TABLE pk1 (id INT PRIMARY KEY, c INT)")
	for _, q := range []string{
		"CREATE TABLE n1 (id INT NULL PRIMARY KEY)",
		"CREATE TABLE n2 (id INT NULL, PRIMARY KEY (id))",
		"ALTER TABLE pk2 MODIFY c INT NULL",
		"ALTER TABLE pk1 CHANGE id id2 INT NULL",
		"ALTER TABLE pk1 DROP PRIMARY KEY, ADD COLUMN k INT NULL PRIMARY KEY",
		"ALTER TABLE pk1 DROP PRIMARY KEY, MODIFY c INT NULL, ADD PRIMARY KEY (c)",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "All parts of a PRIMARY KEY must be NOT NULL") {
			t.Errorf("%s: err = %v, want 1171", q, err)
		}
	}
	// A second primary key is 1068 before its NULL column, as in MySQL.
	if _, err := db.Exec(ctx, "ALTER TABLE pk1 ADD COLUMN k INT NULL PRIMARY KEY"); err == nil || !strings.Contains(err.Error(), "ultiple primary key defined") {
		t.Errorf("ADD COLUMN k INT NULL PRIMARY KEY: err = %v, want 1068", err)
	}
	// Columns outside the key may be declared NULL, and a key the
	// statement drops no longer counts.
	mustExec("ALTER TABLE pk1 MODIFY c INT NULL")
	mustExec("ALTER TABLE pk1 DROP PRIMARY KEY, MODIFY id INT NULL")
	mustExec("CREATE TABLE n3 (id INT NOT NULL PRIMARY KEY, c INT NULL)")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM pk1"); got != "0" {
		t.Errorf("pk1 rows %q", got)
	}
}
