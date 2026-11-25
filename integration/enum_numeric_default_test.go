package integration

import (
	"strings"
	"testing"
)

// A number as an ENUM or SET column's DEFAULT must name a member, and the
// default is then the member at that position (or the SET members of that
// bit mask), as MySQL 8.4 reads it: ENUM('a','b') DEFAULT 2 is 1067,
// ENUM('2','1') DEFAULT 1 is '2'. Such defaults were stored as the
// number's text.
func TestEnumNumericDefault(t *testing.T) {
	db, ctx := p2db(t)
	for _, sql := range []string{"CREATE TABLE y4 (c ENUM('a','b') DEFAULT 2)", "CREATE TABLE y5 (c SET('a','b') DEFAULT 2)"} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Invalid default value for 'c'") {
			t.Errorf("%s: err = %v, want 1067", sql, err)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE y9 (c ENUM('2','1') DEFAULT 1, d SET('x','3') DEFAULT 3, e ENUM('a','1.5') DEFAULT 1.5)")
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE y9")
	for _, want := range []string{"`c` enum('2','1') DEFAULT '2'", "`d` set('x','3') DEFAULT 'x,3'", "`e` enum('a','1.5') DEFAULT 'a'"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, show)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO y9 () VALUES ()")
	if got := rowsToStr(t, db, ctx, "SELECT c, d, e FROM y9"); got != "2|x,3|a" {
		t.Fatalf("defaults = %q", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE y9 ALTER COLUMN c SET DEFAULT 2")
	if _, err := db.Exec(ctx, "ALTER TABLE y9 ALTER COLUMN c SET DEFAULT 3"); err == nil {
		t.Fatal("SET DEFAULT 3 of ENUM('2','1') was accepted")
	}
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'y9' AND COLUMN_NAME = 'c'"); got != "1" {
		t.Fatalf("COLUMN_DEFAULT = %q", got)
	}
}
