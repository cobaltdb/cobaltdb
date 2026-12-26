package engine

import (
	"strings"
	"testing"
)

// INSERT ... ON DUPLICATE KEY UPDATE through a WITH CHECK OPTION view
// whose updated row fails the view reports a value the inserted row's
// column refuses first (1366), as MySQL converts the row before it meets
// the duplicate.
func TestViewUpsertReportsValueErrorFirst(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE vt (id INT PRIMARY KEY, a INT, b VARCHAR(5))",
		"INSERT INTO vt VALUES (3, 1, 'c'), (4, NULL, 'b')",
		"CREATE VIEW v1 AS SELECT id, a, b FROM vt WHERE a IS NOT NULL WITH LOCAL CHECK OPTION",
		"CREATE VIEW v4 AS SELECT id, a, b FROM v1 WHERE a <> 2 WITH LOCAL CHECK OPTION",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	_, err := db.Exec(ctx, "INSERT INTO v4 (id, a, b) VALUES (4, 'x', 'ab') ON DUPLICATE KEY UPDATE b = VALUES(b)")
	if err == nil || !strings.Contains(err.Error(), "invalid integer value") {
		t.Errorf("got %v, want the 1366 for 'x'", err)
	}
	_, err = db.Exec(ctx, "INSERT INTO v4 (id, a, b) VALUES (4, 5, 'ab') ON DUPLICATE KEY UPDATE b = VALUES(b)")
	if err == nil || !strings.Contains(err.Error(), "CHECK OPTION") {
		t.Errorf("got %v, want CHECK OPTION failed", err)
	}
}
