package integration

import "testing"

// Unaliased expression columns of a derived table or CTE are named after
// their text, as MySQL names them (`id+1`, `UPPER('x')`, `lit`,
// `COUNT(*)`); they were `expr`, `UPPER()` and column_N, so SELECT * gave
// clients other names and t.`id+1` failed.
func TestDerivedColumnNamesFollowTheirText(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE dn (id INT)")
	mustExec(t, db, ctx, "INSERT INTO dn VALUES (1)")
	for _, tc := range []struct {
		sql  string
		cols []string
	}{
		{"SELECT * FROM (SELECT id+1, UPPER('x'), 'lit' FROM dn) x", []string{"id+1", "UPPER('x')", "lit"}},
		{"SELECT * FROM (SELECT 1 + 1) z", []string{"1 + 1"}},
		{"SELECT * FROM (SELECT 'a' UNION SELECT 'b') t", []string{"a"}},
		{"WITH c AS (SELECT COUNT(*) FROM dn) SELECT * FROM c", []string{"COUNT(*)"}},
		{"SELECT x.`id+1` FROM (SELECT id+1 FROM dn) x", []string{"id+1"}},
	} {
		rows, err := db.Query(ctx, tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		got := rows.Columns()
		_ = rows.Close()
		if len(got) != len(tc.cols) {
			t.Errorf("%s: columns %q, want %q", tc.sql, got, tc.cols)
			continue
		}
		for i := range got {
			if got[i] != tc.cols[i] {
				t.Errorf("%s: columns %q, want %q", tc.sql, got, tc.cols)
				break
			}
		}
	}
}

// A view's unaliased expression columns are named after their text too,
// as MySQL names the view's columns.
func TestViewColumnNamesFollowTheirText(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE dv (id INT)")
	mustExec(t, db, ctx, "INSERT INTO dv VALUES (1)")
	mustExec(t, db, ctx, "CREATE VIEW vv AS SELECT id+1, UPPER('x'), 'lit', id FROM dv")
	rows, err := db.Query(ctx, "SELECT * FROM vv")
	if err != nil {
		t.Fatal(err)
	}
	got := rows.Columns()
	_ = rows.Close()
	want := []string{"id+1", "UPPER('x')", "lit", "id"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Errorf("view columns %q, want %q", got, want)
	}
	if v := rowsToStr(t, db, ctx, "SELECT vv.`id+1` FROM vv"); v != "2" {
		t.Errorf("vv.`id+1` = %q, want 2", v)
	}
}
