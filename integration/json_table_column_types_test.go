package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONTableColumnTypes pins that JSON_TABLE columns carry their
// declared types to clients, as in MySQL: a DECIMAL(6,2) column is sent
// with scale 2 (1.50; it was 1.5), FOR ORDINALITY is an unsigned integer.
func TestJSONTableColumnTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	rows, err := db.Query(ctx, "SELECT jt.* FROM JSON_TABLE('[{\"p\": 1.5, \"s\": \"a\"}]', '$[*]' COLUMNS (rn FOR ORDINALITY, p DECIMAL(6,2) PATH '$.p', s VARCHAR(5) PATH '$.s')) jt")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	rows.Close()
	want := []string{"INT UNSIGNED", "DECIMAL(6,2)", "VARCHAR(5)"}
	if len(hints) != 3 || hints[0] != want[0] || hints[1] != want[1] || hints[2] != want[2] {
		t.Errorf("hints = %v, want %v", hints, want)
	}
}
