package engine

import (
	"strings"
	"testing"
)

// SHOW CREATE VIEW writes GROUP_CONCAT as MySQL does: expressions as a
// list, ORDER BY with ASC/DESC and the separator, never the separator as
// a second argument.
func TestGroupConcatViewDefinitionText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE gv (id INT PRIMARY KEY, s VARCHAR(5))",
		"CREATE VIEW gvv AS SELECT GROUP_CONCAT(s SEPARATOR '-') AS a, GROUP_CONCAT(s, id ORDER BY id) AS b, GROUP_CONCAT(DISTINCT s ORDER BY s DESC SEPARATOR '') AS c FROM gv",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	got := queryRowsText(t, db, ctx, "SHOW CREATE VIEW gvv")
	for _, want := range []string{
		"group_concat(`gv`.`s` separator '-') AS `a`",
		"group_concat(`gv`.`s`,`gv`.`id` order by `gv`.`id` ASC separator ',') AS `b`",
		"group_concat(distinct `gv`.`s` order by `gv`.`s` DESC separator '') AS `c`",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE VIEW = %s, missing %s", got, want)
		}
	}
}
