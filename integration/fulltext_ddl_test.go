package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// FULLTEXT keys were dropped by the parser in CREATE TABLE and ALTER TABLE
// ADD FULLTEXT, and SHOW CREATE TABLE never listed full-text indexes, so a
// mysqldump of the server lost them and MySQL then rejected MATCH ...
// AGAINST on the restored tables. DROP TABLE also left the table's
// full-text indexes behind, so loading a dump again (DROP TABLE IF EXISTS,
// CREATE TABLE ... FULLTEXT KEY) failed with "already exists".
func TestFullTextKeysSurviveShowCreate(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	ddl := "CREATE TABLE d (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, FULLTEXT KEY ft (title, body))"
	mustExec(t, db, ctx, ddl)
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1, 'Hello world', 'cobalt'), (2, 'other', 'text')")
	mustExec(t, db, ctx, "ALTER TABLE d ADD FULLTEXT INDEX ft_body (body)")
	mustExec(t, db, ctx, "CREATE FULLTEXT INDEX ft_title ON d (title)")

	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE d")
	for _, want := range []string{"FULLTEXT KEY `ft` (`title`,`body`)", "FULLTEXT KEY `ft_body` (`body`)", "FULLTEXT KEY `ft_title` (`title`)"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %s:\n%s", want, show)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT INDEX_NAME, INDEX_TYPE FROM information_schema.STATISTICS WHERE TABLE_NAME = 'd' AND INDEX_NAME LIKE 'ft%' ORDER BY INDEX_NAME, SEQ_IN_INDEX"); got != "ft|FULLTEXT;ft|FULLTEXT;ft_body|FULLTEXT;ft_title|FULLTEXT" {
		t.Errorf("information_schema.STATISTICS: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM d WHERE MATCH(title, body) AGAINST ('cobalt')"); got != "1" {
		t.Errorf("MATCH: %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE d DROP INDEX ft_body")
	if show = rowsToStr(t, db, ctx, "SHOW CREATE TABLE d"); strings.Contains(show, "ft_body") {
		t.Errorf("ft_body still listed after DROP INDEX:\n%s", show)
	}

	// The SHOW CREATE TABLE text loads again after DROP TABLE.
	mustExec(t, db, ctx, "DROP TABLE d")
	created := strings.SplitN(show, "|", 2)[1]
	mustExec(t, db, ctx, created)
	if again := rowsToStr(t, db, ctx, "SHOW CREATE TABLE d"); again != show {
		t.Errorf("reloaded table differs:\n%s\nwant\n%s", again, show)
	}
}

// Full-text indexes follow RENAME COLUMN, RENAME TABLE and DROP COLUMN, a
// dropped one stays dropped after reopening (Save never deleted its
// persisted definition), and DROP TABLE's rollback restores them.
func TestFullTextIndexesFollowDDL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fts.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE d (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, FULLTEXT KEY ft (title, body), FULLTEXT (body))",
		"ALTER TABLE d RENAME COLUMN body TO content",
		"RENAME TABLE d TO dd",
		"ALTER TABLE dd DROP COLUMN title",
		"CREATE TABLE gone (id INT PRIMARY KEY, x TEXT, FULLTEXT KEY gone_ft (x))",
		"DROP TABLE gone",
		"BEGIN",
		"DROP TABLE dd",
		"ROLLBACK",
	} {
		mustExec(t, db, ctx, s)
	}
	want := "dd|CREATE TABLE `dd` (\n  `id` int NOT NULL,\n  `content` text,\n  PRIMARY KEY (`id`),\n  FULLTEXT KEY `body` (`content`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE dd"); got != want {
		t.Errorf("before reopen:\n%s\nwant\n%s", got, want)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE dd"); got != want {
		t.Errorf("after reopen:\n%s\nwant\n%s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE gone (id INT PRIMARY KEY, x TEXT, FULLTEXT KEY gone_ft (x))")
}

// CREATE TABLE LIKE and the CLI's schema dump (DB.TableSchema) wrote the
// storage class (TEXT, REAL, INTEGER) instead of the declared type, so the
// copy lost VARCHAR lengths, DECIMAL scales, TINYINT ranges, UNSIGNED and
// ENUM checks and DATETIME result types; LIKE also dropped FULLTEXT keys.
func TestCreateTableLikeKeepsDeclaredTypes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE d (id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT, title VARCHAR(5), price DECIMAL(10,2), st ENUM('a','b'), n TINYINT CHECK (n > 0), ts DATETIME, body TEXT, FULLTEXT KEY ft (title, body))")
	mustExec(t, db, ctx, "CREATE TABLE d2 LIKE d")
	src := strings.SplitN(rowsToStr(t, db, ctx, "SHOW CREATE TABLE d"), "|", 2)[1]
	dst := strings.SplitN(rowsToStr(t, db, ctx, "SHOW CREATE TABLE d2"), "|", 2)[1]
	if want := strings.NewReplacer("`d`", "`d2`", "d_chk_1", "d2_chk_1").Replace(src); dst != want {
		t.Errorf("CREATE TABLE LIKE:\n%s\nwant\n%s", dst, want)
	}
	mustExec(t, db, ctx, "INSERT INTO d2 (title, price, st, n) VALUES ('abc', 1.555, 'b', 3)")
	if got := rowsToStr(t, db, ctx, "SELECT price FROM d2"); got != "1.56" {
		t.Errorf("DECIMAL(10,2) copy stored %s", got)
	}
	for _, bad := range []string{
		"INSERT INTO d2 (title) VALUES ('toolong')",
		"INSERT INTO d2 (st) VALUES ('z')",
		"INSERT INTO d2 (n) VALUES (300)",
		"INSERT INTO d2 (n) VALUES (-1)",
		"INSERT INTO d2 (id) VALUES (-5)",
	} {
		if _, err := db.Exec(ctx, bad); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
	schema, err := db.TableSchema("d")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"INT UNSIGNED", "VARCHAR(5)", "DECIMAL(10,2)", "ENUM('a','b')", "TINYINT CONSTRAINT d_chk_1 CHECK (n > 0)", "DATETIME"} {
		if !strings.Contains(strings.ToUpper(schema), strings.ToUpper(want)) {
			t.Errorf("TableSchema lacks %s:\n%s", want, schema)
		}
	}
}
