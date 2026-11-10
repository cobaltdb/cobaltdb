package engine

import (
	"context"
	"strings"
	"testing"
)

// CREATE TABLE ... LIKE copies a table through TableSchema, which wrote
// an expression default without its parentheses: DEFAULT (NOW()) came
// back as DEFAULT NOW(), shown as CURRENT_TIMESTAMP instead of (now()).
func TestCreateTableLikeKeepsExpressionDefaults(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, c DATETIME DEFAULT (NOW()), s INT DEFAULT (10*2), d DATETIME DEFAULT CURRENT_TIMESTAMP)",
		"CREATE TABLE u4 LIKE u",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var name, ddl string
	if err := db.QueryRow(ctx, "SHOW CREATE TABLE u4").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"`c` datetime DEFAULT (now())", "`s` int DEFAULT ((10 * 2))", "`d` datetime DEFAULT CURRENT_TIMESTAMP"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE u4 lacks %q:\n%s", want, ddl)
		}
	}
}
