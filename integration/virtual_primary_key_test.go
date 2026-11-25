package integration

import (
	"strings"
	"testing"
)

// A VIRTUAL generated column cannot be part of a primary key (MySQL's
// 3106); a STORED one can. Such keys were accepted. Through the embedded
// API an INTEGER key left out took a row id even when it was a generated
// column, so its rows were keyed 1, 2, ... while holding the computed
// value, and lookups by the key missed them.
func TestVirtualGeneratedColumnPrimaryKey(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE z4 (id INT NOT NULL, g INT AS (id + 1) VIRTUAL)")
	for _, sql := range []string{
		"CREATE TABLE z1 (id INT, g INT AS (id + 1) VIRTUAL PRIMARY KEY)",
		"CREATE TABLE z2 (id INT, g INT AS (id + 1), PRIMARY KEY (id, g))",
		"ALTER TABLE z4 ADD PRIMARY KEY (g)",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Defining a virtual generated column as primary key") {
			t.Errorf("%s: err = %v, want 3106", sql, err)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE z3 (id INT, g INT AS (id + 1) STORED, PRIMARY KEY (id, g))")
	mustExec(t, db, ctx, "ALTER TABLE z3 DROP PRIMARY KEY, ADD PRIMARY KEY (g)")
	mustExec(t, db, ctx, "INSERT INTO z3 (id) VALUES (1), (2)")
	if got := rowsToStr(t, db, ctx, "SELECT g FROM z3 WHERE g = 3"); got != "3" {
		t.Fatalf("g = %q", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE z6 (id INT, g INT AS (id * 10) STORED PRIMARY KEY)")
	mustExec(t, db, ctx, "INSERT INTO z6 (id) VALUES (1), (2)")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM z6 WHERE g = 20"); got != "2" {
		t.Fatalf("z6 lookup = %q", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO z6 (id) VALUES (1)"); err == nil {
		t.Fatal("duplicate computed key accepted")
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE z6"); !strings.HasSuffix(got, "OK") {
		t.Fatalf("CHECK TABLE: %q", got)
	}
}
