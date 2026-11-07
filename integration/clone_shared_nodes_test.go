package integration

import "testing"

// A multi-table DELETE lists each JOIN table in USING too, and the
// catalog pairs them by pointer. Statement copies (procedure bodies run as
// copies with their parameters substituted; session temporary tables bind
// on a copy) duplicated the shared node, the JOIN lost its pairing and ran
// as a second, unconditioned table: DELETE p FROM p JOIN t ON ... WHERE
// ... deleted every row of p.
func TestCopiedMultiTableDeleteKeepsItsJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY, v INT)",
		"INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)",
		"CREATE TABLE w (id INT PRIMARY KEY, n INT)",
		"INSERT INTO w VALUES (1, 10), (2, 20), (3, 30)",
		"CREATE PROCEDURE purge(lim INT) BEGIN DELETE p FROM p JOIN w ON w.id = p.id WHERE w.n > lim; END",
		"CALL purge(15)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM p ORDER BY id"); got != "1" {
		t.Errorf("rows left after CALL purge(15) = %q, want 1", got)
	}
}
