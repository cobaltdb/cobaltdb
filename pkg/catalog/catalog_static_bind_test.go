package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// StaticBindError and StaticSetOpOrderError (#74) claim an error only
// where definitions decide it as MySQL 8.4 and 8.0 do; anything else is
// nil, so the caller keeps the later 1051 rather than inventing an error.
func TestStaticBindDecidesOnlyWhatDefinitionsDecide(t *testing.T) {
	c := newTestCatalog(t)
	intCols := func(names ...string) []*query.ColumnDef {
		cols := make([]*query.ColumnDef, len(names))
		for i, n := range names {
			cols[i] = &query.ColumnDef{Name: n, Type: query.TokenInteger}
		}
		return cols
	}
	createTestTable(t, c, "dw", intCols("id", "v", "w"))
	createTestTable(t, c, "dx", intCols("id", "k"))
	parse := func(sql string) query.Statement {
		t.Helper()
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return stmt
	}
	for _, tc := range []struct{ sql, want string }{
		{`SELECT d.nosuch FROM dw d`, "Unknown column 'd.nosuch' in 'field list'"},
		{`SELECT d.id FROM dw d JOIN dx f USING (k)`, "Unknown column 'k' in 'from clause'"},
		{`SELECT d.zz FROM dw d JOIN dx f USING (nosuch)`, "Unknown column 'nosuch' in 'from clause'"},
		{`SELECT d.zz FROM dw d JOIN dx f USING (id)`, "Unknown column 'd.zz' in 'field list'"},
		{`SELECT d.id, SUM(d.v) OVER (PARTITION BY d.pp) FROM dw d`, "Unknown column 'd.pp' in 'window partition by'"},
		{`SELECT SUM(d.v) OVER (ORDER BY d.qq) FROM dw d ORDER BY d.oo`, "Unknown column 'd.oo' in 'order clause'"},
		{`SELECT d.id AS k, SUM(d.v) OVER (PARTITION BY k) FROM dw d`, "Unknown column 'k' in 'window partition by'"},
		{`SELECT id FROM dw a JOIN dw b ON a.id = b.id`, "ambiguous column name: id in field list"},
		// Undecided: no claim.
		{`SELECT id FROM dw d JOIN dx f USING (id)`, ""},                                        // a merged name
		{`SELECT d.id FROM dw d JOIN dx f USING (id) JOIN dw g USING (id)`, ""},                 // merged by an earlier USING
		{`SELECT d.id, SUM(d.v) OVER (PARTITION BY id) FROM dw d JOIN dx x ON x.id = d.id`, ""}, // MySQL finds it in the select list
		{`SELECT d.id FROM dw d WHERE d.id IN (SELECT nosuch FROM dx)`, ""},                     // expression subqueries (#77)
		{`SELECT q.x FROM (SELECT COUNT(id) FROM dw) q`, ""},                                    // an expression column's name
		{`SELECT d.id FROM dw d WHERE SUM(d.v) OVER () > 1`, ""},                                // a window outside the select list
		{`SELECT d.id FROM (SELECT id FROM dw UNION SELECT id FROM dx ORDER BY dw.id) d`, ""},
	} {
		sel, ok := parse(tc.sql).(*query.SelectStmt)
		if !ok {
			t.Fatalf("%s: not a SELECT", tc.sql)
		}
		target := sel
		if sel.From != nil && sel.From.Subquery != nil && tc.want == "" {
			target = sel.From.Subquery // the parenthesized query's wrapper
		}
		got := ""
		if err := c.StaticBindError(target, nil); err != nil {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("%s: %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{`SELECT id FROM dw UNION SELECT id FROM dx ORDER BY nosuch`, "Unknown column 'nosuch' in 'order clause'"},
		{`SELECT id AS q FROM dw UNION SELECT id FROM dx ORDER BY id`, "Unknown column 'id' in 'order clause'"},
		{`SELECT id FROM dw UNION SELECT id FROM dx ORDER BY 2`, "Unknown column '2' in 'order clause'"},
		{`SELECT id AS q FROM dw UNION SELECT id FROM dx ORDER BY q, 1`, ""},
		{`SELECT * FROM dw UNION SELECT * FROM dw ORDER BY nosuch`, ""},  // a star's names
		{`SELECT id + 1 FROM dw UNION SELECT id FROM dx ORDER BY 1`, ""}, // an expression's name
	} {
		u, ok := parse(tc.sql).(*query.UnionStmt)
		if !ok {
			t.Fatalf("%s: not a set operation", tc.sql)
		}
		got := ""
		if err := StaticSetOpOrderError(u); err != nil {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("%s: %q, want %q", tc.sql, got, tc.want)
		}
	}
}
