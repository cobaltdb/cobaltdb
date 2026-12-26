package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUnsignedAndBinaryResultTypes pins MySQL 8.4's result types: + - * %
// DIV with an UNSIGNED integer operand and CAST AS UNSIGNED are BIGINT
// UNSIGNED (they were BIGINT, so drivers read signed values), and CAST AS
// BINARY and string functions of a binary operand are binary strings
// (they were VARCHAR, so drivers decoded their bytes as text).
func TestUnsignedAndBinaryResultTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE w (u BIGINT UNSIGNED, si SMALLINT UNSIGNED, i INT, vb VARBINARY(4), s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO w VALUES (5, 2, 3, 0x00ff, 'ab')")
	rows, err := db.Query(ctx, "SELECT u + 1, si * i, u DIV 2, u % 7, CAST(i AS UNSIGNED), i + 1, CAST(s AS BINARY(4)), CONCAT(vb, 'x'), LEFT(s, 1) FROM w")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	rows.Close()
	want := []string{"BIGINT UNSIGNED", "BIGINT UNSIGNED", "BIGINT UNSIGNED", "BIGINT UNSIGNED", "BIGINT UNSIGNED", "BIGINT", "VARBINARY(4)", "VARBINARY(8)", "VARCHAR(1)"} // MySQL 8.4: CONCAT(vb, 'x') counts 'x' at four bytes
	if len(hints) != len(want) {
		t.Fatalf("hints = %v", hints)
	}
	for i := range want {
		if hints[i] != want[i] {
			t.Errorf("column %d: hint %q, want %q (all: %v)", i, hints[i], want[i], hints)
		}
	}
}
