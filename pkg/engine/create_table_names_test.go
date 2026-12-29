package engine

import (
	"strings"
	"testing"
)

// TestCreateTableNameErrors: CHECK names are unique in the schema (case
// ignored), table and column names past 64 characters are 1059, a table
// name ending in a space is 1103, and 6125 names an unnamed foreign key
// by its place among the table's unnamed keys, as in MySQL.
func TestCreateTableNameErrors(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (id INT PRIMARY KEY, v INT)",
		"CREATE TABLE c1 (a INT, CONSTRAINT cz CHECK (a > 0))",
	)
	long := strings.Repeat("a", 65)
	for _, c := range []struct{ q, want string }{
		{"CREATE TABLE c2 (a INT, CONSTRAINT CZ CHECK (a > 0))", "Duplicate check constraint name 'CZ'."},
		{"CREATE TABLE c2 (a INT, CONSTRAINT k CHECK (a > 0), CONSTRAINT K CHECK (a < 9))", "Duplicate check constraint name 'K'."},
		{"CREATE TABLE c2 (a INT CHECK (a > 0)); ALTER TABLE c2 ADD CONSTRAINT cz CHECK (a < 9)", "Duplicate check constraint name 'cz'."},
		{"CREATE TABLE " + long + " (a INT)", "Identifier name '" + long + "' is too long"},
		{"CREATE TABLE c3 (" + long + " INT)", "Identifier name '" + long + "' is too long"},
		{"CREATE TABLE `c3 ` (a INT)", "Incorrect table name 'c3 '"},
		{"CREATE TABLE c4 (id INT, x INT, FOREIGN KEY (x) REFERENCES p(id), FOREIGN KEY (id) REFERENCES p(v))",
			"Failed to add the foreign key constraint. Missing unique key for constraint 'c4_ibfk_2' in the referenced table 'p'"},
	} {
		var err error
		for _, q := range strings.Split(c.q, "; ") {
			if _, err = db.Exec(ctx, q); err != nil {
				break
			}
		}
		if err == nil || strings.TrimPrefix(err.Error(), "parse error: ") != c.want {
			t.Errorf("%s: %v, want %s", c.q, err, c.want)
		}
	}
}
