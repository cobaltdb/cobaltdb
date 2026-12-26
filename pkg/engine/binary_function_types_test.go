package engine

import (
	"context"
	"strings"
	"testing"
)

// Functions that always return a binary string are typed VARBINARY (or a
// BLOB) as in MySQL, so drivers read their bytes (UNHEX and FROM_BASE64
// were VARCHAR), and STR_TO_DATE with a constant format has the format's
// type even when every value is NULL (it was VARCHAR).
func TestBinaryFunctionAndStrToDateTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(context.Background(), "SELECT UNHEX('414243'), FROM_BASE64('YWJj'), "+
		"UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db'), INET6_ATON('::1'), UNCOMPRESS(COMPRESS('abc')), "+
		"STR_TO_DATE('2024', '%Y'), STR_TO_DATE('10', '%H'), STR_TO_DATE('2024 10', '%Y %H'), "+
		"STR_TO_DATE('1.5', '%s.%f')")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	got := strings.Join(rows.ColumnTypeHints(), "|")
	if want := "VARBINARY(12)|VARBINARY(12)|VARBINARY(16)|VARBINARY(16)|LONGBLOB|DATE|TIME|DATETIME|TIME(6)"; got != want {
		t.Errorf("hints\n got  %s\n want %s", got, want)
	}
}
