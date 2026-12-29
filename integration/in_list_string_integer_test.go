package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An INTEGER column IN a list with a string that is no number reads the
// column's index by the string's leading number ('a' is 0), as MySQL's
// range does, so a DOUBLE sum adds in index order; a list of constant
// strings warns once per string, as MySQL converts it before reading
// rows. Values are MySQL 8.4's.
func TestInListStringOnIntegerColumn(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	session := engine.NewSession()
	session.SetSequentialUpdateSet(true) // a MySQL protocol session
	sess := engine.WithSession(context.Background(), session)
	mustExec(t, db, sess, "CREATE TABLE il (id INT PRIMARY KEY, g INT, f DOUBLE, KEY kg (g))")
	mustExec(t, db, sess, "INSERT INTO il VALUES (2, 0, 2.25), (6, 2, 7), (7, 2, 2.25), (9, 2, 7), (13, 0, 7), (17, 0, 7), (20, 0, 0.001), (21, 5, 1)")
	if got, want := rowsToStr(t, db, sess, "SELECT SUM(f), COUNT(*) FROM il WHERE g IN ('a', 2)"), "32.501000000000005|7"; got != want {
		t.Errorf("SUM over g IN ('a', 2) = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, sess, "SELECT GROUP_CONCAT(id ORDER BY id) FROM il WHERE g IN ('2x', '2.5', 5)"), "6,7,9,21"; got != want {
		t.Errorf("g IN ('2x', '2.5', 5) = %s, want %s", got, want)
	}
	rowsToStr(t, db, sess, "SELECT COUNT(*) FROM il WHERE g IN ('x.5', 'y')")
	if got, want := rowsToStr(t, db, sess, "SHOW WARNINGS"),
		"Warning|1292|Truncated incorrect DOUBLE value: 'x.5';Warning|1292|Truncated incorrect DOUBLE value: 'y'"; got != want {
		t.Errorf("warnings %q, want %q", got, want)
	}
}
