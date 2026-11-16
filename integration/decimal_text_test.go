package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A DECIMAL converted to text lost its scale: CONCAT('v=', price) for a
// DECIMAL(8,3) of 1.5 was 'v=1.5' (MySQL: 'v=1.500'), and CEILING(-0.125)
// printed -0; GROUP_CONCAT(DISTINCT d) dropped the scale. Expected values are MySQL 8.4's.
func TestDecimalTextKeepsScale(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dt (id INT PRIMARY KEY, d DECIMAL(8,3), e DECIMAL(5,1), r REAL)")
	mustExec(t, db, ctx, "INSERT INTO dt VALUES (1, 1.5, 2.5, 1.5), (2, 0, NULL, 0), (3, -0.125, 1, 2)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT CONCAT('v=', d), CONCAT_WS(',', id, d), CAST(d AS CHAR), CONCAT(dt.d) FROM dt ORDER BY id",
			"v=1.500|1,1.500|1.500|1.500;v=0.000|2,0.000|0.000|0.000;v=-0.125|3,-0.125|-0.125|-0.125"},
		{"SELECT CONCAT(d * 2), CONCAT(d + e), CONCAT(d * e), CONCAT(d - 1), CONCAT(d * r), CONCAT(d / 2) FROM dt WHERE id = 1",
			"3.000|4.000|3.7500|0.500|2.25|0.7500000"},
		{"SELECT CONCAT(1, 2.50), CONCAT(1e0), CONCAT(r) FROM dt WHERE id = 1", "12.50|1|1.5"},
		{"SELECT CEILING(d), FLOOR(d) FROM dt WHERE id = 3", "0|-1"},
		// GROUP_CONCAT(DISTINCT) wrote 0,1.5 (MySQL: 0.000,1.500).
		{"SELECT GROUP_CONCAT(DISTINCT d ORDER BY d), GROUP_CONCAT(DISTINCT e) FROM dt", "-0.125,0.000,1.500|1.0,2.5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
