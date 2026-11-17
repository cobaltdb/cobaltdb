package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestWarningsNameTheirRow pins MySQL 8.4's diagnostics of multi-row
// writes: a warning names the row it is about (INSERT IGNORE's rows, LOAD
// DATA's lines across batches), where every warning said row 1; a DECIMAL
// column refuses text as a decimal value; and ROW_COUNT() after LOAD DATA
// is its affected rows (-1 before).
func TestWarningsNameTheirRow(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(filepath.Join(dir, "w.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, t TINYINT, amt DECIMAL(6,2))")
	mustExec(t, db, ctx, "INSERT IGNORE INTO w VALUES (1, 1, 1), (2, 300, 1), (3, 1, 'abc')")
	got := rowsToStr(t, db, ctx, "SHOW WARNINGS")
	for _, want := range []string{"t", "at row 2", "decimal value", "at row 3"} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW WARNINGS = %s, missing %q", got, want)
		}
	}
	if strings.Contains(got, "at row 1") {
		t.Errorf("SHOW WARNINGS = %s, names row 1", got)
	}

	// The MySQL protocol hands LOCAL content over with the context.
	lctx := engine.WithLoadDataContent(ctx, []byte("10,1,1\n11,999,1\n"))
	mustExec(t, db, lctx, "LOAD DATA LOCAL INFILE 'l.csv' INTO TABLE w FIELDS TERMINATED BY ','")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "at row 2") {
		t.Errorf("LOAD DATA warnings = %s, want row 2", got)
	}
	rctx := engine.WithLoadDataContent(ctx, []byte("10,2,1\n11,3,1\n"))
	mustExec(t, db, rctx, "LOAD DATA LOCAL INFILE 'l.csv' REPLACE INTO TABLE w FIELDS TERMINATED BY ','")
	if got := rowsToStr(t, db, ctx, "SELECT ROW_COUNT()"); got != "4" {
		t.Errorf("ROW_COUNT() after LOAD DATA REPLACE = %s, want 4", got)
	}
	// A strict multi-row INSERT's error names its row too.
	_, err = db.Exec(ctx, "INSERT INTO w VALUES (20, 1, 1), (21, 1, 1), (22, 500, 1)")
	if err == nil || !strings.HasSuffix(err.Error(), " at row 3") {
		t.Errorf("strict INSERT error = %v, want ... at row 3", err)
	}
}
