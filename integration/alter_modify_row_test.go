package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterModifyNamesTheRow pins MySQL 8.4's ALTER TABLE ... MODIFY
// errors: they name the row whose value does not convert ("at row 3");
// the engine's message named none, so clients read row 1.
func TestAlterModifyNamesTheRow(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cv (id INT PRIMARY KEY, b INT, d VARCHAR(20), e TEXT)")
	mustExec(t, db, ctx, "INSERT INTO cv VALUES (1, 5, '2024-01-02', 'x'), (2, -3, '2024-02-30', 'long text here'), (3, 300, '20240315', NULL)")
	for q, want := range map[string]string{
		"ALTER TABLE cv MODIFY b TINYINT":    " at row 3",
		"ALTER TABLE cv MODIFY d DATE":       " at row 2",
		"ALTER TABLE cv MODIFY e VARCHAR(5)": " at row 2",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.HasSuffix(err.Error(), want) {
			t.Errorf("%s: err = %v, want suffix %q", q, err, want)
		}
	}
}
