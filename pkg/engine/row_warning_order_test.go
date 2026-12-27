package engine

import (
	"strings"
	"testing"
)

// TestRowWarningsInAssignmentOrder pins MySQL's order of a row's
// conditions: the order the statement assigns the columns in (INSERT's
// column list or the table's columns, UPDATE's SET list), whatever the
// kind of each.
func TestRowWarningsInAssignmentOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "SET sql_mode = ''",
		"CREATE TABLE wo (id INT PRIMARY KEY, t TINYINT, v VARCHAR(3) NOT NULL, e ENUM('a','b'))",
		"INSERT INTO wo VALUES (3, 1000, NULL, 'z'), (4, 1000, 'xxxxx', 'z')")
	cols := func(got string) string {
		var out []string
		for _, f := range strings.Split(got, "column '")[1:] {
			out = append(out, f[:strings.IndexByte(f, '\'')])
		}
		return strings.Join(out, " ")
	}
	got := queryRowsText(t, db, ctx, "SHOW WARNINGS")
	if c := cols(strings.ReplaceAll(got, "Column '", "column '")); c != "t v e t v e" {
		t.Errorf("INSERT warning columns %q: %s", c, got)
	}
	execAll(t, db, ctx, "UPDATE wo SET v = NULL, e = 'z', t = 1000")
	got = queryRowsText(t, db, ctx, "SHOW WARNINGS")
	if c := cols(strings.ReplaceAll(got, "Column '", "column '")); c != "v e t v e t" {
		t.Errorf("UPDATE warning columns %q: %s", c, got)
	}
}
