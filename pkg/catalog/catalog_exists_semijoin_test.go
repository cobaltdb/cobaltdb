package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// planExistsSemiJoin decorrelates only EXISTS subqueries whose one
// correlation is a numeric equality and whose rest reads no outer value;
// integration/exists_semijoin_test.go checks the results.
func TestPlanExistsSemiJoin(t *testing.T) {
	c := newTestCatalog(t)
	for _, s := range []string{
		"CREATE TABLE s (id INTEGER PRIMARY KEY, k INTEGER, flag INTEGER, name TEXT)",
		"CREATE TABLE t (id INTEGER PRIMARY KEY, sid INTEGER, txt TEXT)",
	} {
		stmt, err := query.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.CreateTable(stmt.(*query.CreateTableStmt)); err != nil {
			t.Fatal(err)
		}
	}
	outer := append([]ColumnDef(nil), c.tables["t"].Columns...)
	for i := range outer {
		outer[i].sourceTbl = "t"
	}
	for _, tc := range []struct {
		sub  string
		plan bool
	}{
		{"SELECT * FROM s WHERE s.id = t.sid AND s.flag = 1", true},
		{"SELECT 1 FROM s WHERE t.sid = s.k", true},
		{"SELECT 1 FROM s x WHERE x.id = t.sid AND x.name <> 'a'", true},
		{"SELECT 1 FROM s WHERE s.id = t.sid AND s.k = t.id", false},                // two correlations
		{"SELECT 1 FROM s WHERE s.name = t.txt", false},                             // text: collations
		{"SELECT COUNT(*) FROM s WHERE s.id = t.sid", false},                        // always one row
		{"SELECT 1 FROM s WHERE s.id = t.sid LIMIT 1", false},                       // LIMIT
		{"SELECT 1 FROM s WHERE s.id = t.sid AND s.k > t.id", false},                // rest reads t
		{"SELECT 1 FROM s WHERE s.id = t.sid AND s.k IN (SELECT id FROM t)", false}, // nested
		{"SELECT 1 FROM s WHERE s.id + 0 = t.sid", false},
	} {
		stmt, err := query.Parse("SELECT id FROM t WHERE EXISTS (" + tc.sub + ")")
		if err != nil {
			t.Fatalf("%s: %v", tc.sub, err)
		}
		q := stmt.(*query.SelectStmt).Where.(*query.ExistsExpr).Subquery
		if got := c.planExistsSemiJoin(q, outer) != nil; got != tc.plan {
			t.Errorf("%s: plan %v, want %v", tc.sub, got, tc.plan)
		}
	}
}
