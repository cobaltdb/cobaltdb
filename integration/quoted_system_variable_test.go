package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL accepts a system variable's name in backquotes, after an optional
// scope (@@`version_comment`, @@GLOBAL.`innodb_page_size`), and names the
// column as written. GLPI's installer checks @@GLOBAL.`innodb_page_size`;
// CobaltDB read the quoted part as a column (1054) and the install failed.
func TestQuotedSystemVariableNames(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	if _, err := db.Exec(ctx, "SET autocommit = 1"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT @@GLOBAL.`innodb_page_size`, @@`innodb_page_size`, @@session.`autocommit`, @@`autocommit`, @@autocommit, @@innodb_page_size AS p")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	// Column names copied from MySQL 8.4.
	if got, want := strings.Join(rows.Columns(), "|"), "@@GLOBAL.`innodb_page_size`|@@`innodb_page_size`|@@session.`autocommit`|@@`autocommit`|@@autocommit|p"; got != want {
		t.Errorf("columns %s, want %s", got, want)
	}
	if !rows.Next() {
		t.Fatal("no row")
	}
	vals := make([]interface{}, 6)
	ptrs := make([]interface{}, 6)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, v := range vals {
		got = append(got, strings.TrimSpace(strings.ReplaceAll(fmt.Sprint(v), "\n", "")))
	}
	if strings.Join(got, "|") != "16384|16384|1|1|1|16384" {
		t.Errorf("values %v", got)
	}
}
