package engine

import (
	"context"
	"strings"
	"testing"
)

// TestEmptyLiteralColumnName: SELECT ” names its column ” (with or
// without FROM, in set operations, derived tables and CTEs), and adjacent
// string literals are named by the first ('a' 'b' is a), as MySQL names
// them; CREATE TABLE ... AS SELECT ” is MySQL's incorrect column name.
func TestEmptyLiteralColumnName(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (a INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"SELECT ''":                             "",
		"SELECT '' UNION SELECT 'a'":            "",
		"SELECT * FROM (SELECT '') d":           "",
		"SELECT '', a FROM t":                   ",a",
		"WITH c AS (SELECT '') SELECT * FROM c": "",
		"SELECT * FROM (SELECT '' FROM t) d":    "",
		"SELECT 'a' 'b', 'x'":                   "a,x",
		"SELECT '' AS e":                        "e",
	} {
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := strings.Join(r.Columns(), ","); got != want {
			t.Errorf("%s: columns %q, want %q", q, got, want)
		}
		r.Close()
	}
	if _, err := db.Exec(ctx, "CREATE TABLE z AS SELECT ''"); err == nil || !strings.Contains(err.Error(), "Incorrect column name ''") {
		t.Errorf("CREATE TABLE AS SELECT '': %v, want incorrect column name", err)
	}
}
