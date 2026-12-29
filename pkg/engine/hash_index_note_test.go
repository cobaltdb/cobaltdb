package engine

import (
	"strings"
	"testing"
)

// TestHashIndexNote pins MySQL's note 3502 for each index declared USING
// HASH (InnoDB builds a B-tree).
func TestHashIndexNote(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE uh (a INT, b INT, KEY k (a) USING HASH, UNIQUE KEY u USING HASH (b))")
	got := queryRowsText(t, db, ctx, "SHOW WARNINGS")
	if strings.Count(got, "This storage engine does not support the HASH index algorithm") != 2 || !strings.HasPrefix(got, "Note,") {
		t.Errorf("CREATE TABLE warnings %q", got)
	}
	execAll(t, db, ctx, "CREATE INDEX k3 ON uh (a, b) USING HASH")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); strings.Count(got, "HASH index algorithm") != 1 {
		t.Errorf("CREATE INDEX warnings %q", got)
	}
	queryRowsText(t, db, ctx, "SELECT uh.a FROM uh JOIN uh u2 USING (a)")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "" {
		t.Errorf("JOIN ... USING noted: %q", got)
	}
}
