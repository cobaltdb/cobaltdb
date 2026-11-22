package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAutoIncrementColumnMustLeadKey pins MySQL 8.4 (InnoDB): a table has
// at most one AUTO_INCREMENT column, it must be the first column of a key
// (1075), and it is NOT NULL; MODIFY making a column AUTO_INCREMENT
// numbers its NULL and 0 values. All of these were accepted or kept.
func TestAutoIncrementColumnMustLeadKey(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE x1 (id INT AUTO_INCREMENT, v INT)",
		"CREATE TABLE x2 (id INT AUTO_INCREMENT, v INT, KEY (v, id))",
		"CREATE TABLE x3 (g INT, n INT AUTO_INCREMENT, PRIMARY KEY (g, n))",
		"CREATE TABLE x4 (a INT AUTO_INCREMENT, b INT AUTO_INCREMENT, PRIMARY KEY (a), KEY (b))",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "only one auto column") {
			t.Errorf("%s: err = %v, want 1075", q, err)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE ok1 (id INT AUTO_INCREMENT, v INT, KEY (id, v))")
	mustExec(t, db, ctx, "CREATE TABLE ok2 (id INT AUTO_INCREMENT, UNIQUE (id))")
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, n INT)")
	for _, q := range []string{
		"ALTER TABLE t MODIFY n INT AUTO_INCREMENT",
		"ALTER TABLE t ADD COLUMN m INT AUTO_INCREMENT",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "only one auto column") {
			t.Errorf("%s: err = %v, want 1075", q, err)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE t ADD COLUMN m INT AUTO_INCREMENT, ADD KEY (m)")
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, IS_NULLABLE FROM information_schema.COLUMNS WHERE COLUMN_NAME IN ('id', 'm') AND TABLE_NAME IN ('ok1', 't') ORDER BY TABLE_NAME, COLUMN_NAME"); got != "ok1|NO;t|NO;t|NO" {
		t.Errorf("nullability = %q", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE r (id INT, v INT, KEY (id))")
	mustExec(t, db, ctx, "INSERT INTO r VALUES (NULL, 1), (5, 2), (NULL, 3), (0, 4)")
	mustExec(t, db, ctx, "ALTER TABLE r MODIFY id INT AUTO_INCREMENT")
	mustExec(t, db, ctx, "INSERT INTO r (v) VALUES (5)")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM r ORDER BY v"); got != "1;5;6;7;8" {
		t.Errorf("MODIFY ... AUTO_INCREMENT ids = %q, want 1;5;6;7;8", got)
	}
}
