package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMultiValuedIndex pins MySQL 8's multi-valued index key part,
// CAST(j->'$.tags' AS UNSIGNED ARRAY): CREATE TABLE failed with a parse
// error, so a schema using one could not be loaded.
func TestMultiValuedIndex(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE mv (id INT PRIMARY KEY, j JSON, INDEX tags ((CAST(j->'$.tags' AS UNSIGNED ARRAY))))")
	mustExec(t, db, ctx, `INSERT INTO mv VALUES (1, '{"tags":[1,2,3]}'), (2, '{"tags":[3,4]}'), (3, '{"tags":[]}'), (4, '{"x":1}')`)
	if got := rowsToStr(t, db, ctx, "SELECT id FROM mv WHERE 3 MEMBER OF (j->'$.tags') ORDER BY id"); got != "1;2" {
		t.Errorf("MEMBER OF = %s, want 1;2", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM mv WHERE JSON_OVERLAPS(j->'$.tags', CAST('[4,9]' AS JSON))"); got != "2" {
		t.Errorf("JSON_OVERLAPS = %s, want 2", got)
	}
	create := rowsToStr(t, db, ctx, "SHOW CREATE TABLE mv")
	if !strings.Contains(create, "KEY `tags` ((cast(json_extract(`j`,_utf8mb4'$.tags') as unsigned array)))") {
		t.Errorf("SHOW CREATE TABLE lost the multi-valued key part:\n%s", create)
	}
}

// TestNgramFullText pins FULLTEXT ... WITH PARSER ngram: the key was a
// parse error, and Chinese/Japanese text without spaces is searched by
// its two-character tokens, as MySQL's ngram parser does.
func TestNgramFullText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ng (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, FULLTEXT KEY ft (title, body) WITH PARSER ngram COMMENT 'cjk')")
	mustExec(t, db, ctx, "INSERT INTO ng VALUES (1, '数据库', '数据库系统概论'), (2, 'MySQL', 'database system design'), (3, '系统管理', '管理员手册'), (4, '東京', '東京タワー'), (5, 'abc', 'abcd efgh')")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM ng WHERE MATCH(title, body) AGAINST ('系统') ORDER BY id", "1;3"},
		{`SELECT id FROM ng WHERE MATCH(title, body) AGAINST ('"系统概"' IN BOOLEAN MODE) ORDER BY id`, "1"},
		{"SELECT id FROM ng WHERE MATCH(title, body) AGAINST ('東京' IN BOOLEAN MODE) ORDER BY id", "4"},
		{"SELECT id FROM ng WHERE MATCH(title, body) AGAINST ('bcd') ORDER BY id", "5"},
		{"SELECT id, ROUND(MATCH(title, body) AGAINST ('系统'), 4) FROM ng WHERE id IN (1, 2) ORDER BY id", "1|0.1584;2|0"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	create := rowsToStr(t, db, ctx, "SHOW CREATE TABLE ng")
	if !strings.Contains(create, "FULLTEXT KEY `ft` (`title`,`body`) COMMENT 'cjk' /*!50100 WITH PARSER `ngram` */ ") {
		t.Errorf("SHOW CREATE TABLE lost the parser or comment:\n%s", create)
	}
}

// TestInvisibleIndexes pins INVISIBLE keys: they were accepted and then
// reported visible, so SHOW CREATE TABLE and dumps made them visible.
func TestInvisibleIndexes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE iv (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ua (a) INVISIBLE)")
	mustExec(t, db, ctx, "CREATE INDEX ib ON iv (b) INVISIBLE")
	mustExec(t, db, ctx, "INSERT INTO iv VALUES (1, 1, 1)")
	if _, err := db.Exec(ctx, "INSERT INTO iv VALUES (2, 1, 2)"); err == nil {
		t.Error("an invisible UNIQUE key was not enforced")
	}
	want := "ib|NO;PRIMARY|YES;ua|NO"
	if got := rowsToStr(t, db, ctx, "SELECT INDEX_NAME, IS_VISIBLE FROM information_schema.STATISTICS WHERE TABLE_NAME = 'iv' ORDER BY INDEX_NAME"); got != want {
		t.Errorf("IS_VISIBLE = %s, want %s", got, want)
	}
	create := rowsToStr(t, db, ctx, "SHOW CREATE TABLE iv")
	if !strings.Contains(create, "UNIQUE KEY `ua` (`a`) /*!80000 INVISIBLE */") || !strings.Contains(create, "KEY `ib` (`b`) /*!80000 INVISIBLE */") {
		t.Errorf("SHOW CREATE TABLE lost INVISIBLE:\n%s", create)
	}
	mustExec(t, db, ctx, "ALTER TABLE iv ALTER INDEX ib VISIBLE")
	if got := rowsToStr(t, db, ctx, "SELECT IS_VISIBLE FROM information_schema.STATISTICS WHERE TABLE_NAME = 'iv' AND INDEX_NAME = 'ib'"); got != "YES" {
		t.Errorf("after ALTER INDEX ib VISIBLE: %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE iv2 LIKE iv")
	if got := rowsToStr(t, db, ctx, "SELECT INDEX_NAME, IS_VISIBLE FROM information_schema.STATISTICS WHERE TABLE_NAME = 'iv2' ORDER BY INDEX_NAME"); got != "ib|YES;PRIMARY|YES;ua|NO" {
		t.Errorf("CREATE TABLE LIKE visibility = %s", got)
	}
}
