package integration

import (
	"context"
	"strings"
	"testing"
)

// TestColumnUniqueOnPrimaryKeyColumn pins MySQL 8.4: a column UNIQUE on a
// primary key column (alone or part of a composite key) is a unique key of
// its own, listed by SHOW CREATE TABLE. It was left as a column flag,
// checked by reading the whole table on every write and missing from the
// table's keys.
func TestColumnUniqueOnPrimaryKeyColumn(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE u1 (id INT, a INT NOT NULL UNIQUE KEY, PRIMARY KEY (id, a))",
		"CREATE TABLE u2 (id INT PRIMARY KEY UNIQUE, a INT)",
		"CREATE TABLE u8 (id INT AUTO_INCREMENT, x INT UNIQUE, PRIMARY KEY (id, x), KEY k (x))",
		"CREATE TABLE u10 (id INT, a INT, PRIMARY KEY (id, a))",
		"ALTER TABLE u10 MODIFY a INT UNIQUE",
	} {
		mustExec(t, db, ctx, q)
	}
	cases := []struct{ table, want string }{
		{"u1", "PRIMARY KEY (`id`,`a`),\n  UNIQUE KEY `a` (`a`)\n)"},
		{"u2", "PRIMARY KEY (`id`),\n  UNIQUE KEY `id` (`id`)\n)"},
		{"u8", "PRIMARY KEY (`id`,`x`),\n  UNIQUE KEY `x` (`x`),\n  KEY `k` (`x`)\n)"},
		{"u10", "PRIMARY KEY (`id`,`a`),\n  UNIQUE KEY `a` (`a`)\n)"},
	}
	for _, c := range cases {
		got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+c.table)
		if !strings.Contains(got, c.want) {
			t.Errorf("SHOW CREATE TABLE %s = %s, want it to hold %s", c.table, got, c.want)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO u1 VALUES (1, 5), (2, 5)"); err == nil || !strings.Contains(err.Error(), "index a") {
		t.Errorf("duplicate a: got %v, want the unique index a refusing it", err)
	}
}
