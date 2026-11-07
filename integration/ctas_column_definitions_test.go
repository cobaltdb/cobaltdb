package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CREATE TABLE t (column definitions) [AS] SELECT ... failed to parse, and
// a CTAS query with UNION did too. As in MySQL 8.4, declared columns the
// query does not return come first, then the query's columns in its
// order; declared ones keep their definition (keys, defaults, types).
func TestCTASWithColumnDefinitions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ctas.db")
	ctx := context.Background()
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(10), amt INT)",
		"INSERT INTO src VALUES (1,'a',2),(2,'b',NULL),(3,'a',3)",
		"CREATE TABLE x2 (a INT, b VARCHAR(10)) AS SELECT 1 AS a, 'q' AS b",
		"CREATE TABLE x3 (id INT PRIMARY KEY, note VARCHAR(5) DEFAULT 'n') SELECT id, name FROM src",
		"CREATE TABLE x4 (name VARCHAR(10) NOT NULL, total INT, UNIQUE KEY (name)) SELECT name, SUM(amt) total FROM src GROUP BY name",
		"CREATE TABLE x7 AS SELECT id FROM src WHERE id < 2 UNION ALL SELECT 5",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE x5 (id INT PRIMARY KEY) SELECT id FROM src UNION ALL SELECT 1"); err == nil {
		t.Error("CTAS with a duplicate primary key succeeded")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(ctx, "INSERT INTO x3 (id) VALUES (9)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO x3 (id) VALUES (1)"); err == nil {
		t.Error("x3's declared PRIMARY KEY was not kept")
	}
	if _, err := db.Exec(ctx, "INSERT INTO x4 (name) VALUES ('a')"); err == nil {
		t.Error("x4's UNIQUE KEY was not kept")
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT * FROM x2", "1|q"},
		{"SELECT * FROM x3 ORDER BY id", "n|1|a;n|2|b;n|3|a;n|9|NULL"},
		{"SELECT * FROM x4 ORDER BY name", "a|5;b|NULL"},
		{"SELECT * FROM x7 ORDER BY id", "1;5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
	if _, err := db.Exec(ctx, "SELECT * FROM x5"); err == nil {
		t.Error("x5 exists after its CTAS failed")
	}
}

// CTAS columns took a type inferred from the values: VARCHAR(10) became
// TEXT, DECIMAL(6,2) REAL, ENUM text, DATETIME(3) text. A column read from
// a table column keeps the column's declared type, as in MySQL.
func TestCTASKeepsDeclaredTypes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(10), amt DECIMAL(6,2), d DATETIME(3), e ENUM('a','b'), u INT UNSIGNED)",
		"INSERT INTO src VALUES (1,'a',1.5,'2024-01-01 00:00:00.5','a',3),(2,'b',NULL,NULL,'b',4)",
		"CREATE TABLE c1 AS SELECT id, name, amt, d, e, u FROM src",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	want := "id|int;name|varchar(10);amt|decimal(6,2);d|datetime(3);e|enum('a','b');u|int unsigned"
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'c1' ORDER BY ORDINAL_POSITION"); got != want {
		t.Errorf("column types:\n got %s\nwant %s", got, want)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c1 (id, e) VALUES (3, 'z')"); err == nil {
		t.Error("c1.e accepted a value outside its ENUM")
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, name, amt, d, e, u FROM c1 ORDER BY id"); got != "1|a|1.5|2024-01-01 00:00:00.500|a|3;2|b|NULL|NULL|b|4" {
		t.Errorf("rows = %s", got)
	}
}
