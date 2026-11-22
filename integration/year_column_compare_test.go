package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestYearColumnComparisons pins MySQL 8.4: a constant compared with a
// YEAR column is converted to a year first (24 and '24' are 2024, 99 is
// 1999, the string '0' is 2000, the number 0 the zero year), with or
// without an index on the column, and the zero year reads as '0000' in
// string contexts (CONCAT, CAST AS CHAR, LENGTH, LIKE, GROUP_CONCAT).
// y = 24 found no row, and CONCAT(y) of the zero year was '0'.
func TestYearColumnComparisons(t *testing.T) {
	for _, ddl := range []string{
		"CREATE TABLE yi (id INT PRIMARY KEY, y YEAR)",
		"CREATE TABLE yi (id INT PRIMARY KEY, y YEAR, KEY ky (y))",
	} {
		db, err := engine.Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, ddl)
		mustExec(t, db, ctx, "INSERT INTO yi VALUES (1, 2024), (2, 0), (3, '0'), (4, 1999), (5, 2069)")
		for q, want := range map[string]string{
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y = 24":                                  "1",
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y = '24'":                                "1",
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y = '0'":                                 "3",
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y = 0":                                   "2",
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y IN ('24', '99')":                       "1,4",
			"SELECT GROUP_CONCAT(id ORDER BY id) FROM yi WHERE y BETWEEN 1 AND 30":                      "1",
			"SELECT COUNT(*) FROM yi WHERE y = 24":                                                      "1",
			"SELECT CONCAT(y), CAST(y AS CHAR), LENGTH(y), IF(y LIKE '00%', 1, 0) FROM yi WHERE id = 2": "0000|0000|4|1",
			"SELECT GROUP_CONCAT(y ORDER BY id) FROM yi":                                                "2024,0000,2000,1999,2069",
		} {
			if got := rowsToStr(t, db, ctx, q); got != want {
				t.Errorf("%s: %s = %q, want %q", ddl, q, got, want)
			}
		}
		_ = db.Close()
	}
}
