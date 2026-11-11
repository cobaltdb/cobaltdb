package integration

import (
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestKeyPartsUseDeclaredColumnSpelling pins MySQL's spelling of key
// parts and of keys named after them: the column as declared, whatever
// case the key definition used (UNIQUE (B) on column b is `b` (`b`)).
// Keys kept the definition's spelling, so SHOW CREATE TABLE, SHOW INDEX
// and duplicate-key messages said B where MySQL says b.
func TestKeyPartsUseDeclaredColumnSpelling(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE tk (Id INT, a INT, b INT, c INT, PRIMARY KEY (ID), UNIQUE (A), UNIQUE (B), KEY (C, A))",
		"CREATE INDEX ix ON tk (B)",
		"ALTER TABLE tk ADD INDEX (C)",
		"INSERT INTO tk VALUES (1, 1, 4, 1)",
	} {
		mustExec(t, db, ctx, s)
	}
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE tk")
	for _, want := range []string{
		"PRIMARY KEY (`Id`)", "UNIQUE KEY `a` (`a`)", "UNIQUE KEY `b` (`b`)",
		"KEY `c` (`c`,`a`)", "KEY `ix` (`b`)", "KEY `c_2` (`c`)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE lacks %s:\n%s", want, got)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'tk' AND INDEX_NAME = 'ix'"); got != "ix|b" {
		t.Errorf("STATISTICS = %s, want ix|b", got)
	}
	_, err := db.Exec(ctx, "INSERT INTO tk VALUES (2, 2, 4, 2)")
	var dup *catalog.DuplicateKeyError
	if !errors.As(err, &dup) || !strings.Contains(dup.MySQLMessage(), "'tk.b'") {
		t.Errorf("duplicate error = %v, want key 'tk.b'", err)
	}
}
