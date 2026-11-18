package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBitColumnTakesBytes pins MySQL's reading of a binary string written
// to a BIT column: its bytes, big-endian. Connector/J and prepared
// statements send BIT values as bytes; 0xff was refused with "Incorrect
// integer value". Numbers keep their value.
func TestBitColumnTakesBytes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, bt BIT(16))")
	if _, err := db.Exec(ctx, "INSERT INTO b VALUES (?, ?), (?, ?), (?, ?)", 1, []byte{0xff}, 2, []byte{0x01, 0x02}, 3, 5); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, bt + 0 FROM b ORDER BY id"); got != "1|255;2|258;3|5" {
		t.Errorf("rows = %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO b VALUES (?, ?)", 4, []byte{1, 2, 3}); err == nil {
		t.Error("3 bytes into BIT(16) accepted")
	}
}
