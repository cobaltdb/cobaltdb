package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// DEFAULT (NULL) is an expression default in MySQL: SHOW CREATE TABLE
// keeps it on every type (TEXT included) and information_schema reports
// EXTRA DEFAULT_GENERATED, while DEFAULT NULL is shown as before. TYPO3
// declares its TEXT and BLOB columns so; CobaltDB dropped the clause.
// Expected values are MySQL 8.4's.
func TestDefaultNullExpression(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tdn (a TEXT DEFAULT NULL, b TEXT DEFAULT (NULL), c LONGBLOB DEFAULT (NULL), d VARCHAR(5) DEFAULT (NULL), e INT DEFAULT (NULL), f JSON DEFAULT (NULL), g TIMESTAMP NULL DEFAULT (NULL), h INT DEFAULT NULL)")
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE tdn")
	for _, want := range []string{"`a` text,", "`b` text DEFAULT (NULL),", "`c` longblob DEFAULT (NULL),", "`d` varchar(5) DEFAULT (NULL),",
		"`e` int DEFAULT (NULL),", "`f` json DEFAULT (NULL),", "`g` timestamp NULL DEFAULT (NULL),", "`h` int DEFAULT NULL"} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, got)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_DEFAULT IS NULL, EXTRA FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tdn' ORDER BY ORDINAL_POSITION"),
		"a|true|;b|true|DEFAULT_GENERATED;c|true|DEFAULT_GENERATED;d|true|DEFAULT_GENERATED;e|true|DEFAULT_GENERATED;f|true|DEFAULT_GENERATED;g|true|DEFAULT_GENERATED;h|true|"; got != want {
		t.Errorf("COLUMNS = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "INSERT INTO tdn () VALUES ()")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM tdn WHERE b IS NULL AND e IS NULL AND g IS NULL"); got != "1" {
		t.Errorf("defaults = %s", got)
	}
}
