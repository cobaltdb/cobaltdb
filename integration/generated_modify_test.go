package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestModifyGeneratedColumn pins MySQL 8.4's ALTER TABLE MODIFY of a
// generated column: its expression and type may change (every row is
// computed again; a value the new type cannot hold fails with 1264),
// while changing VIRTUAL/STORED or turning a column into a generated one
// or back is 3106. Every MODIFY of a generated column was refused.
func TestModifyGeneratedColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY, a INT, v INT AS (a*2) VIRTUAL, s INT AS (a*3) STORED)")
	mustExec(t, db, ctx, "INSERT INTO g (id, a) VALUES (1, 5), (2, NULL)")
	for _, sql := range []string{
		"ALTER TABLE g MODIFY v INT AS (a*10) STORED",
		"ALTER TABLE g MODIFY s INT AS (a+1) VIRTUAL",
		"ALTER TABLE g MODIFY a INT AS (id) VIRTUAL",
		"ALTER TABLE g MODIFY v INT",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Changing the STORED status") {
			t.Errorf("%s: err = %v, want 3106", sql, err)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE g MODIFY s BIGINT AS (a+100) STORED")
	mustExec(t, db, ctx, "ALTER TABLE g MODIFY v INT AS (a*10) VIRTUAL")
	if got := rowsToStr(t, db, ctx, "SELECT * FROM g ORDER BY id"); got != "1|5|50|105;2|NULL|NULL|NULL" {
		t.Errorf("rows = %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE g MODIFY s TINYINT AS (a * 100) STORED"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
		t.Errorf("narrowing MODIFY: err = %v, want 1264", err)
	}
	mustExec(t, db, ctx, "INSERT INTO g (id, a) VALUES (3, 1)")
	if got := rowsToStr(t, db, ctx, "SELECT v, s FROM g WHERE id = 3"); got != "10|101" {
		t.Errorf("new row = %s, want 10|101", got)
	}
}
