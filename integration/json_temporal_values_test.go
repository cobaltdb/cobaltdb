package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONTemporalValues pins how JSON_OBJECT, JSON_ARRAY and the JSON
// aggregates embed temporal values: MySQL stores DATETIME, TIMESTAMP and
// TIME values as JSON date-times with six fractional digits, DATE values
// as the date. CobaltDB wrote them as stored ("2024-01-05 10:00:00").
// Results from MySQL 8.4.
func TestJSONTemporalValues(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, d DATE, dt DATETIME(3), ts TIMESTAMP NULL, tm TIME, s VARCHAR(30))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, '2024-01-05', '2024-01-05 10:00:00.123', '2024-01-05 10:00:00', '10:00:00', '2024-01-05 10:00:00')")
	cases := []struct{ q, want string }{
		{"SELECT JSON_OBJECT('d', d, 'dt', dt, 'ts', ts, 'tm', tm, 's', s) FROM t",
			`{"d": "2024-01-05", "s": "2024-01-05 10:00:00", "dt": "2024-01-05 10:00:00.123000", "tm": "10:00:00.000000", "ts": "2024-01-05 10:00:00.000000"}`},
		{"SELECT JSON_ARRAY(dt, CAST('2024-01-05 10:00' AS DATETIME), DATE('2024-01-05 10:00'), d + INTERVAL 1 DAY, dt + INTERVAL 1 DAY, CAST('10:00' AS TIME)) FROM t",
			`["2024-01-05 10:00:00.123000", "2024-01-05 10:00:00.000000", "2024-01-05", "2024-01-06", "2024-01-06 10:00:00.123000", "10:00:00.000000"]`},
		{"SELECT JSON_ARRAYAGG(tm), JSON_ARRAYAGG(d) FROM t", `["10:00:00.000000"]|["2024-01-05"]`},
		{"SELECT JSON_OBJECT('c', CONCAT(dt)) FROM t", `{"c": "2024-01-05 10:00:00.123"}`},
		{"SELECT dt + 0, tm + 0 FROM t", "20240105100000.123|100000"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s =\n  %s\nwant\n  %s", c.q, got, c.want)
		}
	}
}
