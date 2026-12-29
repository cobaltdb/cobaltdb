package engine

import (
	"strings"
	"testing"
)

// ON DUPLICATE KEY UPDATE through a view WITH CHECK OPTION checks the
// updated row unless the update leaves the record's bytes unchanged:
// 'a' to 'A' under a case-insensitive collation is a change (MySQL
// compares records), so a row the view hides fails with 1369.
func TestViewUpsertCaseChangeIsChecked(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE vuc (id INT PRIMARY KEY, a INT, b VARCHAR(5) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO vuc VALUES (2, 1, 'a')",
		"CREATE VIEW vucv AS SELECT id, a, b FROM vuc WHERE a > 1 WITH CHECK OPTION")
	_, err := db.Exec(ctx, "INSERT INTO vucv (id, a, b) VALUES (2, 3, 'A') ON DUPLICATE KEY UPDATE b = VALUES(b)")
	if err == nil || !strings.Contains(err.Error(), "CHECK OPTION failed") {
		t.Errorf("case change: %v, want 1369", err)
	}
	execAll(t, db, ctx, "INSERT INTO vucv (id, a, b) VALUES (2, 3, 'a') ON DUPLICATE KEY UPDATE b = VALUES(b)")
	if got := queryRowsText(t, db, ctx, "SELECT id, a, b FROM vuc"); got != "2,1,a" {
		t.Errorf("rows %s", got)
	}
}

// A view's check reads the value a write stores: SET a = 2.5 of an INT
// column stores 3, which fails a < 3 (it was checked as 2.5), through
// UPDATE and ON DUPLICATE KEY UPDATE alike, computed values included.
func TestViewCheckReadsStoredValue(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE vsv (id INT PRIMARY KEY, a INT, b VARCHAR(5))",
		"INSERT INTO vsv VALUES (5, 2, 'b')",
		"CREATE VIEW vsv1 AS SELECT id, a, b FROM vsv WHERE a < 3 WITH CHECK OPTION")
	for _, q := range []string{
		"UPDATE vsv1 SET a = 2.5 WHERE id = 5",
		"UPDATE vsv1 SET a = a + 0.6 WHERE id = 5",
		"INSERT INTO vsv1 (id, a, b) VALUES (5, 1, 'b') ON DUPLICATE KEY UPDATE a = 2.5",
		"INSERT INTO vsv1 (id, a, b) VALUES (5, 1, 'b') ON DUPLICATE KEY UPDATE a = VALUES(a) + 1.6",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "CHECK OPTION failed") {
			t.Errorf("%s: %v, want 1369", q, err)
		}
	}
	execAll(t, db, ctx, "UPDATE vsv1 SET a = 2.4 WHERE id = 5", "UPDATE vsv1 SET a = a + 0.5e0 WHERE id = 5")
	if got := queryRowsText(t, db, ctx, "SELECT a FROM vsv"); got != "2" {
		t.Errorf("a = %s, want 2", got)
	}
}
