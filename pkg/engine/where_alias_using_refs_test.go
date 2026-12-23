package engine

import (
	"context"
	"strings"
	"testing"
)

// MySQL 8.4 binds SELECT aliases in GROUP BY, HAVING and ORDER BY only: a
// WHERE or select-list reference to one is 1054, also over an empty table
// (it was accepted when no row was read), and a USING column the joined
// tables lack is 1054 in 'from clause'.
func TestWhereAliasAndUsingColumnErrors(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE a (id INT, x INT, y INT)",
		"CREATE TABLE b (id INT, x INT, z INT)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT x AS q FROM a WHERE q > 1", "Unknown column 'q' in 'where clause'"},
		{"SELECT id AS q FROM a WHERE q > 1 AND id > 0", "Unknown column 'q' in 'where clause'"},
		{"SELECT x AS q, q + 1 FROM a", "Unknown column 'q' in 'field list'"},
		{"SELECT * FROM a JOIN b USING (nope)", "Unknown column 'nope' in 'from clause'"},
		{"SELECT a.id FROM a JOIN b USING (y)", "Unknown column 'y' in 'from clause'"},
		{"SELECT a.id FROM a LEFT JOIN b USING (z)", "Unknown column 'z' in 'from clause'"},
	} {
		rows, err := db.Query(ctx, tc.q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", tc.q, err, tc.want)
		}
	}
	for _, q := range []string{
		"SELECT x AS q FROM a GROUP BY q HAVING q > 10 ORDER BY q",
		"SELECT x AS q FROM a ORDER BY q + 1",
		"SELECT SUM(x) AS s FROM a HAVING s > 1",
		"SELECT * FROM a JOIN b USING (id, x)",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		rows.Close()
	}
}
