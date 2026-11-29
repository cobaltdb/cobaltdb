package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A grouped aggregate filters rows while it reads the table when its WHERE
// can be evaluated twice alike (catalog_where_prefilter.go): the groups
// see the transaction's own changes, and the WHERE's warnings come once
// per row. Values are MySQL 8.4's.
func TestGroupedAggregateWherePrefilter(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE gw (id INT PRIMARY KEY, g INT, s VARCHAR(10))")
	mustExec(t, db, sess, "INSERT INTO gw VALUES (1, 1, '5'), (2, 1, 'abc'), (3, 2, '5'), (4, 2, '7'), (5, 3, 'x')")
	if got, want := rowsToStr(t, db, sess, "SELECT g, COUNT(*) FROM gw WHERE s = 5 GROUP BY g ORDER BY g"), "1|1;2|1"; got != want {
		t.Errorf("groups = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, sess, "SHOW WARNINGS"),
		"Warning|1292|Truncated incorrect DOUBLE value: 'abc';Warning|1292|Truncated incorrect DOUBLE value: 'x'"; got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	mustExec(t, db, sess, "BEGIN")
	mustExec(t, db, sess, "UPDATE gw SET s = '5' WHERE id = 4")
	mustExec(t, db, sess, "UPDATE gw SET s = 'no' WHERE id = 1")
	mustExec(t, db, sess, "INSERT INTO gw VALUES (6, 3, '5')")
	mustExec(t, db, sess, "DELETE FROM gw WHERE id = 3")
	if got, want := rowsToStr(t, db, sess, "SELECT g, COUNT(*) FROM gw WHERE s = '5' GROUP BY g ORDER BY g"), "2|1;3|1"; got != want {
		t.Errorf("groups inside the transaction = %s, want %s", got, want)
	}
	mustExec(t, db, sess, "ROLLBACK")
	if got, want := rowsToStr(t, db, sess, "SELECT g, COUNT(*) FROM gw WHERE s = '5' AND RAND() < 2 GROUP BY g ORDER BY g"), "1|1;2|1"; got != want {
		t.Errorf("groups with a varying WHERE = %s, want %s", got, want)
	}
}
