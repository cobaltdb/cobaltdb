package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CHECK constraints and generated columns refuse what MySQL 8.4 refuses:
// non-deterministic builtins (3814, 3763), stored functions, subqueries
// (3815, 3102), aggregates (1111) and window functions (3593). They were
// accepted; a CHECK with a subquery was even stored as text that made the
// database fail to open.
func TestMySQLCheckAndGeneratedRestrictions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE FUNCTION sf() RETURNS INT DETERMINISTIC RETURN 1"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		q    string
		code uint16
		msg  string
	}{
		{"CREATE TABLE zc (a INT, CHECK (a < NOW()))", 3814, "An expression of a check constraint 'zc_chk_1' contains disallowed function: now."},
		{"CREATE TABLE zc (a INT, CHECK (a < CURRENT_TIMESTAMP))", 3814, "An expression of a check constraint 'zc_chk_1' contains disallowed function: now."},
		{"CREATE TABLE zc (a INT, CHECK (a = LENGTH(VERSION())))", 3814, "An expression of a check constraint 'zc_chk_1' contains disallowed function: version()."},
		{"CREATE TABLE zc (a INT, CHECK (a > sf()))", 3814, "An expression of a check constraint 'zc_chk_1' contains disallowed function: `sf`."},
		{"CREATE TABLE zc (a INT, CHECK (a > (SELECT 1)))", 3815, "An expression of a check constraint 'zc_chk_1' contains disallowed function."},
		{"CREATE TABLE zc (a INT, CHECK (EXISTS (SELECT 1)))", 3815, "An expression of a check constraint 'zc_chk_1' contains disallowed function."},
		{"CREATE TABLE zc (a INT CHECK (a IN (SELECT 1)))", 3815, "An expression of a check constraint 'zc_chk_1' contains disallowed function."},
		{"CREATE TABLE zc (a INT, CHECK (a > SUM(a)))", 1111, "Invalid use of group function"},
		{"CREATE TABLE zc (a INT, CHECK (a > ROW_NUMBER() OVER ()))", 3593, "You cannot use the window function 'row_number' in this context.'"},
		{"CREATE TABLE zg (a INT, g INT AS (RAND()))", 3763, "Expression of generated column 'g' contains a disallowed function: rand."},
		{"CREATE TABLE zg (a INT, g INT AS (sf()))", 3763, "Expression of generated column 'g' contains a disallowed function: `sf`."},
		{"CREATE TABLE zg (a INT, g INT AS ((SELECT 1)))", 3102, "Expression of generated column 'g' contains a disallowed function."},
		{"CREATE TABLE zd (a INT DEFAULT ((SELECT 1)))", 3769, "Default value expression of column 'a' contains a disallowed function."},
		{"CREATE TABLE zd (a INT DEFAULT (EXISTS (SELECT 1)))", 3769, "Default value expression of column 'a' contains a disallowed function."},
		{"CREATE TABLE zd (a INT DEFAULT (sf()))", 3770, "Default value expression of column 'a' contains a disallowed function: `sf`."},
		{"CREATE TABLE zd (a INT DEFAULT (SUM(1)))", 1111, "Invalid use of group function"},
	} {
		_, err := db.Exec(ctx, c.q)
		if err == nil {
			t.Errorf("%s: no error", c.q)
			_, _ = db.Exec(ctx, "DROP TABLE IF EXISTS zc, zg, zd")
			continue
		}
		if code, msg := mysqlErrorText(err, "db"); code != c.code || msg != c.msg {
			t.Errorf("%s: %d %q, want %d %q", c.q, code, msg, c.code, c.msg)
		}
	}
	for _, q := range []string{
		"CREATE TABLE ok1 (a INT, d DATE, CHECK (a > 0 AND d > '2000-01-01'), g INT AS (a * 2))",
		"CREATE TABLE ok2 (a INT DEFAULT (FLOOR(RAND() * 10)), t DATETIME DEFAULT (NOW()))",
		"ALTER TABLE ok1 ADD CONSTRAINT c9 CHECK (LENGTH(CONCAT(a, 'x')) < 10)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "ALTER TABLE ok1 ADD CONSTRAINT c10 CHECK (d < CURDATE())"); err == nil {
		t.Error("ALTER TABLE ADD CHECK with CURDATE(): no error")
	}
}
