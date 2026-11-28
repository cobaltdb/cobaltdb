package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// INVISIBLE columns (MySQL 8.0.23) failed to parse; now they are left out
// of SELECT * and of an INSERT without a column list, and are read and
// written when named. Expected results are MySQL 8.4's.
func TestInvisibleColumns(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, c INT INVISIBLE, d VARCHAR(5) DEFAULT 'x')",
		"INSERT INTO w (id, c) VALUES (1, 5)",
		"INSERT INTO w VALUES (2, 'y')",
		"INSERT INTO w SELECT 4, 'q'",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO w VALUES (3, 7, 'z')"); err == nil {
		t.Error("a positional INSERT counted the invisible column")
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT * FROM w ORDER BY id", "1|x;2|y;4|q"},
		{"SELECT id, c, d FROM w ORDER BY id", "1|5|x;2|NULL|y;4|NULL|q"},
		{"SELECT x.*, y.c FROM w x JOIN w y ON y.id = x.id ORDER BY x.id", "1|x|5;2|y|NULL;4|q|NULL"},
		{"SELECT * FROM (SELECT * FROM w) t ORDER BY id", "1|x;2|y;4|q"},
		{"SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS WHERE TABLE_NAME = 'w' ORDER BY ORDINAL_POSITION", "id|;c|INVISIBLE;d|"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
	if _, err := db.Exec(ctx, "ALTER TABLE w ALTER COLUMN c SET VISIBLE"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM w WHERE id = 1"); got != "1|5|x" {
		t.Errorf("after SET VISIBLE: %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE w ALTER COLUMN d SET INVISIBLE, ALTER COLUMN c SET INVISIBLE"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE w ALTER COLUMN id SET INVISIBLE"); err == nil ||
		!strings.Contains(err.Error(), "at least one visible column") {
		t.Errorf("hiding the last visible column: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE none (a INT INVISIBLE)"); err == nil {
		t.Error("a table without visible columns was created")
	}
}

// Functional key parts, INDEX ((expr)), failed to parse. As in MySQL they
// are stored in hidden generated columns: UNIQUE ((LOWER(email))) refuses
// case variants, a WHERE repeating the expression uses the index, the
// columns stay out of SELECT * and metadata, SHOW CREATE TABLE prints the
// expression, DROP INDEX removes them, and they survive a reopen and
// CREATE TABLE LIKE.
func TestFunctionalIndexes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fidx.db")
	ctx := context.Background()
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(100) NOT NULL, d DATE, meta JSON)",
		"INSERT INTO u VALUES (1, 'A@x.com', '2024-01-05', '{\"k\": 1}'), (2, 'b@x.com', '2023-02-01', '{\"k\": 2}')",
		"CREATE UNIQUE INDEX ux_lower ON u ((LOWER(email)))",
		"CREATE INDEX iy ON u ((YEAR(d)), id)",
		"ALTER TABLE u ADD INDEX ((CAST(meta->>'$.k' AS UNSIGNED)))",
		"CREATE TABLE v (id INT PRIMARY KEY, name VARCHAR(20), KEY kn ((UPPER(name))), UNIQUE KEY ((name + 0)))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "INSERT INTO u (id, email) VALUES (3, 'a@X.COM')"); err == nil ||
		!strings.Contains(err.Error(), "ux_lower") {
		t.Errorf("case variant of a functionally unique email: %v", err)
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id FROM u WHERE LOWER(email) = 'a@x.com'", "1"},
		{"SELECT u.id FROM u WHERE LOWER(u.email) = 'b@x.com'", "2"},
		{"SELECT id FROM u WHERE YEAR(d) = 2024", "1"},
		{"SELECT id FROM u WHERE CAST(meta->>'$.k' AS UNSIGNED) = 2", "2"},
		{"SELECT * FROM u WHERE id = 1", `1|A@x.com|2024-01-05|{"k": 1}`},
		{"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'u'", "4"},
		{"SELECT INDEX_NAME, COLUMN_NAME, EXPRESSION FROM information_schema.STATISTICS WHERE TABLE_NAME = 'u' AND INDEX_NAME = 'ux_lower'",
			"ux_lower|NULL|lower(`email`)"}, // MySQL's canonical text
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "EXPLAIN SELECT id FROM u WHERE LOWER(email) = 'a@x.com'"); !strings.Contains(got, "index: ux_lower") {
		t.Errorf("EXPLAIN does not use the functional index: %s", got)
	}
	var ddl string
	if err := db.QueryRow(ctx, "SHOW CREATE TABLE u").Scan(new(string), &ddl); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, "UNIQUE KEY `ux_lower` ((lower(`email`)))") || strings.Contains(ddl, "__fidx") {
		t.Errorf("SHOW CREATE TABLE u:\n%s", ddl)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE u DROP COLUMN d"); err == nil || !strings.Contains(err.Error(), "functional index dependency") {
		t.Errorf("dropping a column a functional index reads: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE INDEX bad ON u ((email))"); err == nil {
		t.Error("a functional index on a bare column was accepted")
	}
	if _, err := db.Exec(ctx, "CREATE TABLE u2 LIKE u"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO u2 (id, email) VALUES (1, 'q'), (2, 'Q')"); err == nil {
		t.Error("CREATE TABLE LIKE lost the functional unique index")
	}
	if _, err := db.Exec(ctx, "DROP INDEX ux_lower ON u"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO u (id, email) VALUES (3, 'a@X.COM')"); err != nil {
		t.Errorf("after DROP INDEX: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO v VALUES (1, '7')"); err != nil {
		t.Fatal(err)
	}
	// 'x' + 0 is a conversion strict mode refuses (MySQL: 3751 for a
	// functional index, 1292 for a generated column).
	if _, err := db.Exec(ctx, "INSERT INTO v VALUES (2, 'x')"); err == nil || !strings.Contains(err.Error(), "Truncated incorrect DOUBLE value: 'x'") {
		t.Errorf("INSERT of 'x' under UNIQUE ((name + 0)): %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO v VALUES (3, '07')"); err == nil {
		t.Error("UNIQUE ((name + 0)) accepted a second 7")
	}
}

// ON DUPLICATE KEY UPDATE did not find the conflicting row of a
// functional unique key (the INSERT failed with 1062): the conflict
// lookup now computes the key's expression over the inserted values.
func TestUpsertOnFunctionalUniqueKey(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE u (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(100), hits INT DEFAULT 0, UNIQUE KEY ue ((LOWER(email))))",
		"INSERT INTO u (email) VALUES ('A@x.com')",
		"INSERT INTO u (email, hits) VALUES ('a@X.COM', 1) ON DUPLICATE KEY UPDATE hits = hits + 1",
		"INSERT INTO u (email, hits) VALUES ('b@x.com', 5) ON DUPLICATE KEY UPDATE hits = hits + 1",
		"INSERT INTO u (email, hits) VALUES ('B@x.com', 5), ('c@x.com', 1) AS nw ON DUPLICATE KEY UPDATE hits = u.hits + nw.hits",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT email, hits FROM u ORDER BY email"); got != "A@x.com|1;b@x.com|10;c@x.com|1" {
		t.Errorf("rows = %s", got)
	}
}
