package query

import "testing"

// END IF (and END LOOP/WHILE/REPEAT) inside a trigger body must not close
// its BEGIN block; END CASE closes a CASE statement.
func TestSplitStatementsCompoundBodies(t *testing.T) {
	sql := "CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW BEGIN IF NEW.a < 0 THEN SET NEW.a = 0; END IF; " +
		"CASE WHEN NEW.b = 1 THEN SET NEW.c = 1; ELSE SET NEW.c = 2; END CASE; SET NEW.d = 1; END; INSERT INTO x VALUES (1); BEGIN; COMMIT;"
	got := SplitStatements(sql)
	want := []string{
		"CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW BEGIN IF NEW.a < 0 THEN SET NEW.a = 0; END IF; " +
			"CASE WHEN NEW.b = 1 THEN SET NEW.c = 1; ELSE SET NEW.c = 2; END CASE; SET NEW.d = 1; END;",
		" INSERT INTO x VALUES (1);", " BEGIN;", " COMMIT;",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d statements: %q", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("statement %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// The tables inside a parenthesized join need SELECT like any other; the
// group's generated name is not a table.
func TestJoinGroupTablesAreAuthorized(t *testing.T) {
	stmt, err := Parse("SELECT u.id FROM u LEFT JOIN (pt JOIN secret s ON s.id = pt.tid) ON pt.pid = u.id")
	if err != nil {
		t.Fatal(err)
	}
	checks, admin, tableless := RequiredTableAccess(stmt)
	var got []string
	for _, c := range checks {
		got = append(got, c.Table+":"+c.Action)
	}
	want := map[string]bool{"u:SELECT": true, "pt:SELECT": true, "secret:SELECT": true}
	if admin || tableless || len(got) != len(want) {
		t.Fatalf("checks %v (admin %v, tableless %v)", got, admin, tableless)
	}
	for _, g := range got {
		if !want[g] {
			t.Errorf("unexpected check %s", g)
		}
	}
}
