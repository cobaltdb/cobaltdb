package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An unknown column of a single-table SELECT is reported before any row
// is read, qualified names included, with the clause MySQL 8.4 names:
// on an empty table `WHERE t.nope = 1` and `ORDER BY t.nope` returned no
// rows, and a bare name in WHERE was reported as in 'field list'.
func TestUnknownQualifiedColumnWithoutRows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE er2 (id INT PRIMARY KEY, a INT)")
	for q, want := range map[string]string{
		"SELECT id FROM er2 WHERE nosuch = 1":         "Unknown column 'nosuch' in 'where clause'",
		"SELECT er2.nosuch FROM er2":                  "Unknown column 'er2.nosuch' in 'field list'",
		"SELECT x.nosuch FROM er2 x":                  "Unknown column 'x.nosuch' in 'field list'",
		"SELECT id FROM er2 WHERE er2.nosuch = 1":     "Unknown column 'er2.nosuch' in 'where clause'",
		"SELECT id FROM er2 ORDER BY er2.zz":          "Unknown column 'er2.zz' in 'order clause'",
		"SELECT COUNT(*) FROM er2 GROUP BY er2.zz":    "Unknown column 'er2.zz' in 'group statement'",
		"SELECT id FROM er2 GROUP BY id HAVING er2.q": "Unknown column 'er2.q' in 'having clause'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: no error, want %s", q, want)
			continue
		}
		if err.Error() != want {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	for _, q := range []string{
		"SELECT er2.id, x.a FROM er2, er2 AS x",
		"SELECT x.id FROM er2 x WHERE x.a IS NULL ORDER BY x.id",
		"SELECT id FROM er2 a WHERE EXISTS (SELECT 1 FROM er2 b WHERE b.id = a.id UNION SELECT 2)",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		rows.Close()
	}
}
