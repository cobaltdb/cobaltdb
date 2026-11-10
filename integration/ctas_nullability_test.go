package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CREATE TABLE ... AS SELECT keeps NOT NULL of the columns it copies and
// makes COUNT `bigint NOT NULL DEFAULT '0'`, and DECIMAL expressions get
// MySQL's precision (SUM(DECIMAL(6,2)) is DECIMAL(28,2), amt * 2
// DECIMAL(7,2)); every column was nullable and every DECIMAL expression
// DECIMAL(65,s).
func TestCTASNullabilityAndDecimalPrecision(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(10) NOT NULL, amt DECIMAL(6,2))",
		"INSERT INTO src VALUES (1, 'a', 1.5), (2, 'b', NULL)",
		"CREATE TABLE c1 AS SELECT id, name, amt FROM src",
		"CREATE TABLE c2 AS SELECT name, SUM(amt) s, AVG(amt) a, COUNT(*) n FROM src GROUP BY name",
		"CREATE TABLE c3 AS SELECT src.amt * 2 AS dbl, src.amt + 1.25 AS pl, src.id FROM src LEFT JOIN src s2 ON 1 = 0",
	} {
		mustExec(t, db, ctx, s)
	}
	for table, wants := range map[string][]string{
		"c1": {"`id` int NOT NULL", "`name` varchar(10) NOT NULL", "`amt` decimal(6,2) DEFAULT NULL"},
		"c2": {"`s` decimal(28,2) DEFAULT NULL", "`a` decimal(10,6) DEFAULT NULL", "`n` bigint NOT NULL DEFAULT '0'"},
		"c3": {"`dbl` decimal(7,2) DEFAULT NULL", "`pl` decimal(7,2) DEFAULT NULL"},
	} {
		got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table)
		for _, w := range wants {
			if !strings.Contains(got, w) {
				t.Errorf("SHOW CREATE TABLE %s: missing %q in %s", table, w, got)
			}
		}
	}
}
