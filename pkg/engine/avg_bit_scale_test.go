package engine

import (
	"context"
	"strings"
	"testing"
)

// AVG of a BIT column is a DECIMAL of scale 4, as MySQL types it (it was
// a DOUBLE: 2.6666666666666665).
func TestAvgBitColumnScale(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE bq (b BIT(4))", "INSERT INTO bq VALUES (b'1010'), (b'0101')"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT AVG(b) FROM bq")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if got := strings.Join(rows.ColumnTypeHints(), "|"); !strings.HasPrefix(got, "DECIMAL(") || !strings.HasSuffix(got, ",4)") {
		t.Errorf("AVG(bit) hint %s, want a DECIMAL of scale 4", got)
	}
}
