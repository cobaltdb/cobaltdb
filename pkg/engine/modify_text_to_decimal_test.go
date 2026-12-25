package engine

import (
	"context"
	"strings"
	"testing"
)

// TestModifyTextToDecimalMessages: MySQL 8.4's copy ALTER converts text
// to DECIMAL with its own messages: text without a leading number is
// 1366 "Incorrect DECIMAL value: '0' for column (empty) at row -1", a leading
// number with junk is 1292 when strict and quiet otherwise, and a value
// rounded to the scale keeps its 1265 note.
func TestModifyTextToDecimalMessages(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for v, want := range map[string]string{
		"''":    "Incorrect DECIMAL value: '0' for column '' at row -1",
		"'abc'": "Incorrect DECIMAL value: '0' for column '' at row -1",
		"'12x'": "Truncated incorrect DECIMAL value: '12x'",
	} {
		execAll(t, db, ctx,
			"DROP TABLE IF EXISTS md",
			"CREATE TABLE md (id INT PRIMARY KEY, c VARCHAR(5))",
			"INSERT INTO md VALUES (1, '5'), (2, "+v+")")
		if _, err := db.Exec(ctx, "ALTER TABLE md MODIFY c DECIMAL(4,1)"); err == nil || err.Error() != want && !strings.HasSuffix(err.Error(), want) {
			t.Errorf("%s: %v, want %q", v, err, want)
		}
	}
	execAll(t, db, ctx,
		"DROP TABLE IF EXISTS md",
		"CREATE TABLE md (id INT PRIMARY KEY, c TEXT)",
		"INSERT INTO md VALUES (1, 'q'), (2, '12x'), (3, '1.25'), (4, '1e2')",
		"SET sql_mode = ''",
		"ALTER TABLE md MODIFY c DECIMAL(4,1)")
	// The embedded session has no protocol mapping: codes read 0.
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Incorrect DECIMAL value: '0' for column '' at row -1 Note,0,Data truncated for column 'c' at row 3"; got != want {
		t.Errorf("warnings %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT c FROM md ORDER BY id"), "0 12 1.3 100"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
}
