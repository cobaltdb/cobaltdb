package engine

import (
	"context"
	"strings"
	"testing"
)

// Arithmetic over temporal functions, CASTs and IFs of temporal values
// takes their numbers' scale, as MySQL 8.4 types it (CURDATE() / 2 is
// 10120612.0000).
func TestTemporalExpressionArithmeticScale(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(context.Background(), "SELECT CURDATE() / 2, NOW(3) * 1, IF(1, CURDATE(), NOW()) * 1.5, "+
		"CAST('2024-01-01' AS DATE) / 2, CAST('10:00:00.5' AS TIME(2)) * 1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	hints := rows.ColumnTypeHints()
	for i, scale := range []string{",4)", ",3)", ",1)", ",4)", ",2)"} {
		if i >= len(hints) || !strings.HasPrefix(hints[i], "DECIMAL(") || !strings.HasSuffix(hints[i], scale) {
			t.Errorf("column %d hint %v, want a DECIMAL ending %s", i, hints, scale)
		}
	}
}
