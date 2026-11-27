package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's parser turns `x IN (v)` into `x = v` and `x NOT IN (v)` into
// `x <> v`, so SHOW CREATE TABLE (CHECK, generated columns) and view texts
// print them so. Superset's migration CHECK (datasource_type IN ('table'))
// differed from MySQL's schema there. Expected texts copied from MySQL 8.4.
func TestSingleValueInCanonicalText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE tin (id INT PRIMARY KEY, a INT, s VARCHAR(10), g INT AS (a IN (7)) VIRTUAL, CONSTRAINT c1 CHECK (s IN ('x')), CONSTRAINT c2 CHECK (a NOT IN (3)), CONSTRAINT c3 CHECK (a IN (1, 2, 3)))",
		"CREATE VIEW vin AS SELECT id, a IN (5) AS b, s NOT IN ('q') AS c FROM tin WHERE a IN (1) AND s NOT IN ('z', 'y')",
	} {
		mustExec(t, db, ctx, q)
	}
	create := rowsToStr(t, db, ctx, "SHOW CREATE TABLE tin")
	for _, want := range []string{
		"`g` int GENERATED ALWAYS AS ((`a` = 7)) VIRTUAL",
		"CONSTRAINT `c1` CHECK ((`s` = _utf8mb4'x'))",
		"CONSTRAINT `c2` CHECK ((`a` <> 3))",
		"CONSTRAINT `c3` CHECK ((`a` in (1,2,3)))",
	} {
		if !strings.Contains(create, want) {
			t.Errorf("SHOW CREATE TABLE lacks %s:\n%s", want, create)
		}
	}
	want := "select `cobaltdb`.`tin`.`id` AS `id`,(`cobaltdb`.`tin`.`a` = 5) AS `b`,(`cobaltdb`.`tin`.`s` <> 'q') AS `c` from `cobaltdb`.`tin` where ((`cobaltdb`.`tin`.`a` = 1) and (`cobaltdb`.`tin`.`s` not in ('z','y')))"
	if got := rowsToStr(t, db, ctx, "SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_NAME = 'vin'"); got != want {
		t.Errorf("VIEW_DEFINITION\n got %s\nwant %s", got, want)
	}
}
