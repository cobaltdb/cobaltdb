package integration

import "testing"

// ALTER TABLE ... MODIFY/CHANGE of a column recomputes the generated
// columns that read it, directly or through another generated column, over
// its converted value, as MySQL's table copy does. They kept the values
// computed from the old type ('2.75x' after the column became 2.8).
func TestModifyRecomputesGeneratedColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE gm (id INT PRIMARY KEY, c TEXT, g VARCHAR(40) AS (CONCAT(c, 'x')) VIRTUAL, " +
			"s VARCHAR(40) AS (CONCAT(g, 'y')) STORED, n INT)",
		"INSERT INTO gm (id, c) VALUES (1, '2.75'), (2, '3')",
		"ALTER TABLE gm MODIFY c DECIMAL(4,1)",
	} {
		mustExec(t, db, ctx, s)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, g, s FROM gm ORDER BY id"), "1|2.8x|2.8xy;2|3.0x|3.0xy"; got != want {
		t.Errorf("after DECIMAL: %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE gm MODIFY c TIME")
	if got, want := rowsToStr(t, db, ctx, "SELECT g, s FROM gm WHERE id = 1"), "00:00:03x|00:00:03xy"; got != want {
		t.Errorf("after TIME: %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE gm CHANGE c c INT")
	if got, want := rowsToStr(t, db, ctx, "SELECT g, s FROM gm WHERE id = 2"), "3x|3xy"; got != want {
		t.Errorf("after CHANGE: %q, want %q", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM gm WHERE g = '3x'"), "2"; got != want {
		t.Errorf("lookup by recomputed value = %q, want %q", got, want)
	}
}
