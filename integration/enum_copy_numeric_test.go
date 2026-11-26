package integration

import "testing"

// An ENUM column copied into a numeric column (INSERT ... SELECT, UPDATE
// ... SET from a joined column) stores the member's position and a SET
// column its bit mask, as MySQL converts them; the member's text failed
// with 1366. Text columns still take the member's text.
func TestEnumSetCopiedIntoNumericColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE es (id INT PRIMARY KEY, e ENUM('a','b','c'), st SET('x','y'))",
		"CREATE TABLE et (id INT PRIMARY KEY, n INT, d DECIMAL(5,1), f DOUBLE, s VARCHAR(5))",
		"INSERT INTO es VALUES (1, 'b', 'x,y'), (2, 'c', 'y'), (3, NULL, '')",
		"INSERT INTO et SELECT id, e, e, e, e FROM es",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT n, d, f, s FROM et ORDER BY id"), "2|2|2|b;3|3|3|c;NULL|NULL|NULL|NULL"; got != want {
		t.Errorf("INSERT ... SELECT: got %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "UPDATE et JOIN es ON es.id = et.id SET et.n = es.st"); err != nil {
		t.Fatal(err)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT n FROM et ORDER BY id"), "3;2;0"; got != want {
		t.Errorf("UPDATE from a SET column: got %q, want %q", got, want)
	}
}
