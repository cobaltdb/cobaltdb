package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestFloatColumnsAreSinglePrecision pins MySQL 8.4's FLOAT: values are
// stored as float32 (0.1 reads back as 0.10000000149011612 in arithmetic
// and does not equal 0.1), FLOAT(M,D) rounds to D decimals, a value past
// float32's range is 1264, string conversions write six significant
// digits, and arithmetic on FLOAT(M,D) keeps D decimals in its type. FLOAT
// columns held the double as written.
func TestFloatColumnsAreSinglePrecision(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE f (id INT PRIMARY KEY, f FLOAT, g FLOAT(7,2), d DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO f VALUES (1, 0.1, 1.005, 0.1), (2, 123456789, 12345.678, 1)")
	for q, want := range map[string]string{
		"SELECT f + 0, f = 0.1, f > 0.1, d = 0.1 FROM f WHERE id = 1":               "0.10000000149011612|false|true|true",
		"SELECT CONCAT(f), CONCAT(d), g + 0 FROM f WHERE id = 1":                    "0.1|0.1|1",
		"SELECT f + 0, CONCAT(f), g FROM f WHERE id = 2":                            "123456792|123457000|12345.6796875",
		"SELECT CAST(f AS DECIMAL(20,10)), ROUND(f, 10) FROM f WHERE id = 1":        "0.1000000015|0.1000000015",
		"SELECT CAST(1.1 AS FLOAT) + 0, f = CAST(0.1 AS FLOAT) FROM f WHERE id = 1": "1.100000023841858|true",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	for _, q := range []string{
		"INSERT INTO f VALUES (3, 3.5e38, 0, 0)",
		"INSERT INTO f VALUES (4, 0, 100000, 0)",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Errorf("%s: err = %v, want out of range", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT f FROM f":                           "FLOAT",
		"SELECT g + 0 FROM f":                       "DOUBLE(53,2)",
		"SELECT g / 2 FROM f":                       "DOUBLE(53,6)",
		"SELECT MAX(f) OVER () FROM f":              "FLOAT",
		"SELECT CAST('1.5' AS DECIMAL(5,2)) FROM f": "DECIMAL(5,2)",
		"SELECT CAST(1.1 AS FLOAT) FROM f":          "FLOAT",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		if len(hints) != 1 || hints[0] != want {
			t.Errorf("%s: hints = %v, want %s", q, hints, want)
		}
	}
}
