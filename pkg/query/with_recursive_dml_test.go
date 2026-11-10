package query

import (
	"sort"
	"testing"
)

// WITH RECURSIVE ... UPDATE keeps its CTEs on the statement (the engine
// materializes them); authorization reads the tables the CTEs read and not
// the CTE names.
func TestWithRecursiveUpdateParsesAndAuthorizes(t *testing.T) {
	stmt, err := Parse("WITH RECURSIVE anc (id) AS (SELECT id FROM coll WHERE id = 1 UNION ALL SELECT c.id FROM coll c JOIN anc ON c.parent = anc.id) UPDATE target JOIN anc ON target.id = anc.id SET target.flag = 1")
	if err != nil {
		t.Fatal(err)
	}
	upd, ok := stmt.(*UpdateStmt)
	if !ok || upd.With == nil || !upd.With.IsRecursive || len(upd.With.CTEs) != 1 {
		t.Fatalf("got %T %+v", stmt, stmt)
	}
	checks, admin, _ := RequiredTableAccess(stmt)
	if admin {
		t.Fatal("admin-only")
	}
	var got []string
	for _, c := range checks {
		got = append(got, c.Table+":"+c.Action)
	}
	sort.Strings(got)
	want := []string{"coll:SELECT", "target:UPDATE"}
	if len(got) != len(want) {
		t.Fatalf("checks %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("checks %v, want %v", got, want)
		}
	}
	del, err := Parse("WITH RECURSIVE s (id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM s WHERE id < 3) DELETE FROM t WHERE id IN (SELECT id FROM s)")
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := del.(*DeleteStmt); !ok || d.With == nil {
		t.Fatalf("DELETE: got %T", del)
	}
}
