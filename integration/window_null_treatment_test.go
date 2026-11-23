package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's window null treatment syntax: NTH_VALUE(...) FROM FIRST and
// RESPECT NULLS (the defaults) parse, FROM LAST, IGNORE NULLS and GROUPS
// frames are 1235 "doesn't yet support"; they were syntax errors.
func TestWindowNullTreatmentSyntax(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, g CHAR(1), v INT)")
	mustExec(t, db, ctx, "INSERT INTO w VALUES (1,'a',10),(2,'a',20),(3,'a',NULL),(4,'b',5)")
	for q, want := range map[string]string{
		"SELECT id, NTH_VALUE(v, 2) FROM FIRST OVER (PARTITION BY g ORDER BY id) FROM w ORDER BY id":                 "1|NULL;2|20;3|20;4|NULL",
		"SELECT id, LAG(v) RESPECT NULLS OVER (ORDER BY id), FIRST_VALUE(v) RESPECT NULLS OVER (ORDER BY id) FROM w": "1|NULL|10;2|10|10;3|20|10;4|NULL|10",
		"SELECT NTH_VALUE(v, 1) FROM FIRST RESPECT NULLS OVER (ORDER BY id) FROM w WHERE id = 1":                     "10",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	for q, what := range map[string]string{
		"SELECT NTH_VALUE(v, 1) FROM LAST OVER () FROM w":                    "FROM LAST",
		"SELECT LAG(v) IGNORE NULLS OVER () FROM w":                          "IGNORE NULLS",
		"SELECT SUM(v) OVER (ORDER BY id GROUPS UNBOUNDED PRECEDING) FROM w": "GROUPS",
	} {
		got := rowsToStr(t, db, ctx, q)
		if !strings.Contains(got, "This version of MySQL doesn't yet support '"+what+"'") {
			t.Errorf("%s: %s", q, got)
		}
	}
}
