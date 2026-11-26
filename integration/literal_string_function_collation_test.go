package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// String functions that build a string from literals (EXPORT_SET,
// MAKE_SET, REPEAT, INSERT, ELT, QUOTE, SUBSTRING_INDEX, ...) compare
// under the connection's collation, as literals do in MySQL 8.4: with a
// case-insensitive default REPEAT('A', 2) = 'aa' holds (it compared
// byte-wise).
func TestLiteralStringFunctionsTakeConnectionCollation(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Open(":memory:", &engine.Options{InMemory: true, DefaultCollation: "utf8mb4_general_ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, ctx, "SELECT REPEAT('A', 2) = 'aa', INSERT('Abc', 1, 1, 'X') = 'xbc', ELT(1, 'ABC') = 'abc', SUBSTRING_INDEX('A,B', ',', 1) = 'a', MAKE_SET(1, 'A') = 'a', REGEXP_INSTR(EXPORT_SET(0, -2, 'Ab c', ',', 4), 'a')")
	if want := "true|true|true|true|true|1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
