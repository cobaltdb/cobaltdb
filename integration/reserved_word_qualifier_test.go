package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A reserved word right before a period qualifies a name, as in MySQL:
// EspoCRM selects `case.id` and `call.id` from its case and call tables
// without quoting them. `case .id` (with a space) stays an error, and
// CASE expressions are unaffected.
func TestReservedWordBeforePeriodIsQualifier(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE `case` (id INT PRIMARY KEY, name TEXT)",
		"CREATE TABLE `call` (id INT PRIMARY KEY, case_id INT)",
		"INSERT INTO `case` VALUES (1, 'a'), (2, 'b')",
		"INSERT INTO `call` VALUES (10, 1), (11, 2)",
		"UPDATE `case` SET name = 'z' WHERE case.id = 2",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT case.id, case.name FROM `case` ORDER BY case.name", "1|a;2|z"},
		{"SELECT call.id, case.name FROM `call` JOIN `case` ON case.id = call.case_id ORDER BY call.id", "10|a;11|z"},
		{"SELECT COUNT(c.id) FROM ((SELECT case.id AS id FROM `case`) UNION (SELECT call.id FROM `call`)) AS c", "4"},
		{"SELECT CASE WHEN id = 1 THEN 'one' ELSE 'other' END FROM `case` ORDER BY id", "one;other"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT case .id FROM `case`"); err == nil || !strings.Contains(err.Error(), "parse") {
		t.Errorf("case .id: err = %v, want a parse error", err)
	}
}
