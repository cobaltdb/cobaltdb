package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Bit operators, BIT_COUNT and the BIT_* aggregates read their operands
// as MySQL 8.4's val_uint does: text by its leading integer ('2.5' | 0 was
// 3, '1e2' | 0 100), a DECIMAL rounded half away from zero, a DOUBLE half
// to even (2.5e0 | 0 was 3); BIT_COUNT of a hex or bit literal counts its
// number (it was NULL).
func TestBitOperandText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ expr, want string }{
		{"'2.5' | 0", "2"},
		{"'2.7' & 7", "2"},
		{"'2.5' << 1", "4"},
		{"'1e2' | 0", "1"},
		{"' 12x' | 0", "12"},
		{"2.5 | 0", "3"},
		{"2.5e0 | 0", "2"},
		{"3.5e0 & 7", "4"},
		{"BIT_COUNT('2.9')", "1"},
		{"BIT_COUNT(2.9)", "2"},
		{"BIT_COUNT(b'101')", "2"},
		{"BIT_COUNT(0x0F)", "4"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+c.expr); got != c.want {
			t.Errorf("%s = %s, want %s", c.expr, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE bq (b BIT(4), s VARCHAR(5), d DECIMAL(3,1))")
	mustExec(t, db, ctx, "INSERT INTO bq VALUES (b'1010', '2.5', 2.5), (b'0101', '1e2', 1.4)")
	if got := rowsToStr(t, db, ctx, "SELECT BIT_OR(b), BIT_XOR(s), BIT_AND(d) FROM bq"); got != "15|3|1" {
		t.Errorf("aggregates: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT s | 0, d | 0 FROM bq ORDER BY b"); got != "1|1;2|3" {
		t.Errorf("column operands: %s", got)
	}
}
