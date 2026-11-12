package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestModifyToUnsignedChecksExistingRows pins MySQL's MODIFY to an
// UNSIGNED type over a negative value: 1264 "Out of range value for column
// 'b' at row 2" in a strict session (it was 1105 "an existing row violates
// its CHECK constraint"), 0 stored in a non-strict one.
func TestModifyToUnsignedChecksExistingRows(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE m (id INT PRIMARY KEY, b INT)")
	mustExec(t, db, ctx, "INSERT INTO m VALUES (1, 1), (2, -1), (3, 5)")
	_, err := db.Exec(ctx, "ALTER TABLE m MODIFY b BIGINT UNSIGNED NOT NULL DEFAULT 0")
	if err == nil || !strings.Contains(err.Error(), "Out of range value for column 'b' at row 2") {
		t.Fatalf("strict MODIFY: err = %v", err)
	}
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "ALTER TABLE m MODIFY b BIGINT UNSIGNED NOT NULL DEFAULT 0")
	if got := rowsToStr(t, db, ctx, "SELECT id, b FROM m ORDER BY id"); got != "1|1;2|0;3|5" {
		t.Fatalf("non-strict MODIFY rows = %s", got)
	}
}
