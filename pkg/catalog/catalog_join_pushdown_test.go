package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// joinTableFilters screens a table only by conditions over that table
// alone, never a null-extended table by the WHERE, and nothing in
// statements with RIGHT/FULL joins.
func TestJoinTableFiltersChoosesConditions(t *testing.T) {
	c := newCTEResourceTestCatalog(t)
	for _, sql := range []string{
		"CREATE TABLE pa (id INTEGER PRIMARY KEY, v INTEGER, g INTEGER)",
		"CREATE TABLE pb (id INTEGER PRIMARY KEY, av INTEGER, s TEXT, g INTEGER)",
	} {
		if _, err := c.ExecuteQuery(sql); err != nil {
			t.Fatal(err)
		}
	}
	str := func(e query.Expression) string {
		if e == nil {
			return "-"
		}
		return exprToSQL(e)
	}
	for _, tc := range []struct{ sql, main, join string }{
		{"SELECT * FROM pa a JOIN pb b ON b.av = a.v WHERE a.v > 1 AND b.s = 'x' AND a.g = b.g", "(a.v > 1)", "(b.s = 'x')"},
		{"SELECT * FROM pa a LEFT JOIN pb b ON b.av = a.v AND b.s = 'x' WHERE a.v > 1 AND b.id IS NULL", "(a.v > 1)", "(b.s = 'x')"},
		{"SELECT * FROM pa a RIGHT JOIN pb b ON b.av = a.v WHERE a.v > 1", "-", "-"},
		{"SELECT * FROM pa JOIN pb ON av = v WHERE v = 2 AND s = 'y' AND g = 1", "(v = 2)", "(s = 'y')"},
		{"SELECT * FROM pa a JOIN pb b ON b.av = a.v WHERE a.v IN (SELECT id FROM pb) AND RAND() > a.g", "-", "-"},
		{"SELECT * FROM pa a JOIN pb b ON b.av = a.v WHERE x.v = 1 AND b.nope = 2", "-", "-"},
		{"SELECT * FROM pa a, pb b WHERE a.v = b.av AND b.g = 4", "-", "(b.g = 4)"},
	} {
		stmt, err := query.Parse(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		sel := whereConditionsIntoJoins(stmt.(*query.SelectStmt))
		f := c.joinTableFilters(sel)
		if got := str(f.main); got != tc.main {
			t.Errorf("%s: main %s, want %s", tc.sql, got, tc.main)
		}
		if got := str(f.join(0)); got != tc.join {
			t.Errorf("%s: join %s, want %s", tc.sql, got, tc.join)
		}
	}
}
