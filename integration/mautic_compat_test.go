package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Mautic 5's segment rebuild counts candidates with `SELECT
// count(leadIdPrimary) count, max(leadIdPrimary) maxId ... FROM (...) sss`:
// a keyword MySQL does not reserve (COUNT, DATE, ...) written as an alias
// without AS was a parse error in the select list and after a table or
// derived table, so every segment rebuild failed. INSERT ... VALUE (MySQL's
// synonym of VALUES) was a parse error too. Expected values are MySQL 8.4's.
func TestKeywordAliasesWithoutAs(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE leads (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO leads VALUE (1, 10)")
	mustExec(t, db, ctx, "INSERT INTO leads VALUE (2, 20), (3, 30)")
	for q, want := range map[string]string{
		"SELECT count(leadIdPrimary) count, max(leadIdPrimary) maxId, min(leadIdPrimary) minId FROM (SELECT DISTINCT l.id as leadIdPrimary FROM leads l WHERE l.v > 10) sss": "2|3|2",
		"SELECT 1 count, 2 date, 3 timestamp, 4 sum":                                      "1|2|3|4",
		"SELECT count.id FROM leads count WHERE count.v > 10 ORDER BY count.id":           "2;3",
		"SELECT x FROM (SELECT 1 x) date":                                                 "1",
		"SELECT d.id FROM leads d JOIN leads timestamp ON timestamp.id = d.id ORDER BY 1": "1;2;3",
		"SELECT id count FROM leads ORDER BY count DESC LIMIT 1":                          "3",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
