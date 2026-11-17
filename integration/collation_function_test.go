package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCollationFunctionReadsColumns pins MySQL 8.4's COLLATION(): a
// column's own collation (binary for a number), an explicit COLLATE, the
// connection's for a literal, binary for NULL, and the argument's through
// UPPER/LEFT; it returned the default collation for every string value.
func TestCollationFunctionReadsColumns(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{DefaultCollation: "utf8mb4_0900_ai_ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cs (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_bin, b VARCHAR(10) COLLATE utf8mb4_general_ci, c VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO cs VALUES (1, 'a', 'a', 'a')")
	q := "SELECT COLLATION(a), COLLATION(b), COLLATION(c), COLLATION(id), COLLATION('x'), COLLATION('x' COLLATE utf8mb4_bin), COLLATION(NULL), COLLATION(UPPER(b)) FROM cs"
	want := "utf8mb4_bin|utf8mb4_general_ci|utf8mb4_0900_ai_ci|binary|utf8mb4_0900_ai_ci|utf8mb4_bin|binary|utf8mb4_general_ci"
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
