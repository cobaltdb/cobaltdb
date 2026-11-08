package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A table with an UNSIGNED column named like a keyword (`order`, Firefly
// III's accounts table) stored its implicit check as `order >= 0`, which
// does not parse: the next open failed ("failed to parse check expression
// for table accounts column order") and the database was unusable. Stored
// expressions now quote such names.
func TestKeywordColumnSurvivesReopen(t *testing.T) {
	path := t.TempDir() + "/kw.db"
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE accounts (id INT PRIMARY KEY, `order` INT UNSIGNED NOT NULL DEFAULT 0, `key` VARCHAR(10) DEFAULT 'k', " +
			"`2nd` INT, CHECK (`key` <> 'bad'), CHECK (`2nd` IS NULL OR `2nd` > 0))",
		"INSERT INTO accounts (id, `order`, `2nd`) VALUES (1, 5, 2)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	for _, s := range []string{"INSERT INTO accounts (id, `order`, `key`) VALUES (2, -1, 'x')", "INSERT INTO accounts (id, `key`) VALUES (3, 'bad')", "INSERT INTO accounts (id, `2nd`) VALUES (4, 0)"} {
		if _, err := db.Exec(ctx, s); err == nil {
			t.Errorf("%s: the checks were lost on reopen", s)
		}
	}
	rows, err := db.Query(ctx, "SELECT `order`, `key`, `2nd` FROM accounts")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var order, second int
	var key string
	if !rows.Next() {
		t.Fatal("no row after reopen")
	}
	if err := rows.Scan(&order, &key, &second); err != nil || order != 5 || key != "k" || second != 2 {
		t.Errorf("row after reopen = %d %q %d (%v)", order, key, second, err)
	}
}
