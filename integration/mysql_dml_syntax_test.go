package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestMySQLLimitSyntax: LIMIT offset, count and single-table
// UPDATE/DELETE ... ORDER BY ... LIMIT n were parse errors. They run on a
// disk database (implicit transactions) and inside an explicit one.
func TestMySQLLimitSyntax(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Open(filepath.Join(t.TempDir(), "limit.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,1,50)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limit offset, count", `SELECT id FROM t ORDER BY id LIMIT 1, 2`, "2;3"},
	})
	rows, err := db.Query(ctx, `SELECT id FROM t ORDER BY id LIMIT ?, ?`, 3, 5)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	_ = rows.Close()
	if got := strings.Join(ids, ";"); got != "4;5" {
		t.Errorf("LIMIT ?, ? = %s, want 4;5", got)
	}

	mustExec(t, db, ctx, `UPDATE t SET v = 0 WHERE g = 1 ORDER BY v DESC LIMIT 2`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"update order limit", `SELECT id, v FROM t ORDER BY id`, "1|10;2|0;3|30;4|40;5|0"},
	})
	mustExec(t, db, ctx, `BEGIN`)
	mustExec(t, db, ctx, `DELETE FROM t ORDER BY v, id LIMIT 2`)
	mustExec(t, db, ctx, `COMMIT`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"delete order limit", `SELECT id FROM t ORDER BY id`, "1;3;4"},
	})
	if _, err := db.Exec(ctx, `UPDATE t SET v = v + 1 WHERE g = ? LIMIT ?`, 2, 1); err != nil {
		t.Fatal(err)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limit placeholder", `SELECT SUM(v) FROM t WHERE g = 2`, "71"},
	})
}

// TestMySQLCastTypes: CAST to SIGNED/UNSIGNED returned the value unchanged
// ('12' stayed a string, 3.7 stayed 3.7), DECIMAL(p, s) did not round and
// CHAR(n) did not truncate.
func TestMySQLCastTypes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"unsigned from text", `SELECT CAST('12' AS UNSIGNED) + 1`, "13"},
		{"signed rounds", `SELECT CAST(3.7 AS SIGNED), CAST(-3.5 AS SIGNED INTEGER)`, "4|-4"},
		{"signed from text truncates", `SELECT CAST('3.7' AS SIGNED)`, "3"},
		{"decimal scale", `SELECT CAST('1.256' AS DECIMAL(10,2)), CAST(1.5 AS DECIMAL)`, "1.26|2"},
		{"char length", `SELECT CAST('hello' AS CHAR(3))`, "hel"},
		{"integer still truncates", `SELECT CAST(3.9 AS INTEGER)`, "3"},
	})
}

// TestMySQLQuerySyntax: MySQL query syntax that was a parse error: BINARY
// and COLLATE, index hints, STRAIGHT_JOIN, SELECT modifiers, LOCK IN SHARE
// MODE; and STR_TO_DATE was an unknown function.
func TestMySQLQuerySyntax(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, v INT)`)
	mustExec(t, db, ctx, `CREATE INDEX t_v ON t (v)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1,'a',1),(2,'B',2),(3,'b',3)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"binary", `SELECT id FROM t WHERE name = BINARY 'b'`, "3"},
		{"collate", `SELECT id FROM t WHERE name COLLATE utf8mb4_bin = 'B'`, "2"},
		{"use index", `SELECT id FROM t USE INDEX (t_v) WHERE v > 1 ORDER BY id`, "2;3"},
		{"force index after alias", `SELECT x.id FROM t AS x FORCE INDEX FOR JOIN (t_v) WHERE x.v = 3`, "3"},
		{"ignore key", `SELECT id FROM t IGNORE KEY (t_v) WHERE v < 2`, "1"},
		{"straight_join", `SELECT a.id FROM t a STRAIGHT_JOIN t b ON a.id = b.id ORDER BY a.id`, "1;2;3"},
		{"modifiers", `SELECT SQL_NO_CACHE DISTINCT HIGH_PRIORITY v FROM t ORDER BY v LIMIT 1`, "1"},
		{"lock in share mode", `SELECT id FROM t WHERE id = 1 LOCK IN SHARE MODE`, "1"},
		{"str_to_date", `SELECT STR_TO_DATE('31/01/2024', '%d/%m/%Y'), STR_TO_DATE('2024-02-30', '%Y-%m-%d')`, "2024-01-31|NULL"},
		{"str_to_date time", `SELECT STR_TO_DATE('May 5, 2023 3:04 PM', '%M %e, %Y %l:%i %p')`, "2023-05-05 15:04:00"},
	})
}

// TestSchemaQualifiedNames: db.table was a parse error in DDL and DML
// (CREATE/ALTER/DROP/TRUNCATE TABLE, INSERT INTO, DELETE FROM, CREATE
// INDEX ... ON, REFERENCES, db.table.column), MySQL's DROP INDEX name ON
// table and DROP TABLE a, b were parse errors.
func TestSchemaQualifiedNames(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE app.p (id INTEGER PRIMARY KEY)",
		"CREATE TABLE IF NOT EXISTS `app`.`t` (id INTEGER PRIMARY KEY, pid INT REFERENCES app.p(id), v INT, KEY k (v))",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, v INT, KEY k (v))",
		"INSERT INTO app.p VALUES (1)",
		"INSERT INTO app.t (id, pid, v) VALUES (1, 1, 1), (2, 1, 2)",
		"UPDATE app.t SET v = 5 WHERE id = 1",
		"DELETE FROM app.t WHERE id = 2",
		"ALTER TABLE app.t ADD COLUMN w INT",
		"CREATE INDEX t_w ON app.t (w)",
		"DROP INDEX k ON u", // u's k was named u_k (k is t's)
		"DROP INDEX t_w ON app.t",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"three-part column", `SELECT app.t.id, t.v FROM app.t`, "1|5"},
		// pid: the index the foreign key on t.pid gets, as in InnoDB.
		{"indexes left", `SELECT index_name FROM information_schema.statistics WHERE index_name <> 'PRIMARY' ORDER BY 1`, "k;pid"},
	})
	mustExec(t, db, ctx, "TRUNCATE TABLE app.t")
	mustExec(t, db, ctx, "DROP TABLE IF EXISTS app.t, u, nosuch")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"dropped", `SHOW TABLES`, "p"},
	})
}

// TestCTEWithDataChanges: WITH ... INSERT|UPDATE|DELETE and MySQL's
// INSERT ... WITH ... SELECT were parse errors; servers routed any WITH
// statement as a read.
func TestCTEWithDataChanges(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)",
		"CREATE TABLE s (id INTEGER PRIMARY KEY, v INT)",
		"INSERT INTO s VALUES (1, 10), (2, 20), (3, 30)",
		"INSERT INTO t WITH x AS (SELECT id, v * 2 AS v FROM s WHERE id < 3) SELECT * FROM x",
		"WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < 14) INSERT INTO t (id, v) SELECT i, i FROM n",
		"WITH big AS (SELECT id FROM s WHERE v >= 20) UPDATE t SET v = -v WHERE id IN (SELECT id FROM big)",
		"WITH a AS (SELECT 11 AS id), b(k) AS (SELECT id + 1 FROM a) DELETE FROM t WHERE id IN (SELECT k FROM b) OR id IN (SELECT id FROM a)",
		"WITH e AS (SELECT id, v FROM s WHERE v > 100) INSERT INTO t SELECT id, v FROM e",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", `SELECT * FROM t ORDER BY id`, "1|20;2|-40;10|10;13|13;14|14"},
	})
	if got := query.WithStatementKind("WITH a AS (SELECT 1) DELETE FROM t WHERE id IN (SELECT * FROM a)"); got != "DELETE" {
		t.Errorf("WithStatementKind = %s, want DELETE", got)
	}
}

// TestDescribeColumns: DESCRIBE and plain SHOW COLUMNS reported internal
// type names (INTEGER, TEXT), a missing default as the string "NULL", a
// string default with its quotes, and no MUL key for indexed columns. Types
// are shown as declared (int, varchar(20)).
func TestDescribeColumns(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE d (a INT, b VARCHAR(20) DEFAULT 'it''s', c INT DEFAULT NULL, `+
		`e TEXT NOT NULL, f INT DEFAULT -1, PRIMARY KEY (a, b))`)
	mustExec(t, db, ctx, `CREATE INDEX d_e ON d (e)`)
	want := "a|int|NO|PRI|NULL|;b|varchar(20)|NO|PRI|it's|;c|int|YES||NULL|;e|text|NO|MUL|NULL|;f|int|YES||-1|"
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"describe", `DESCRIBE d`, want},
		{"show columns", `SHOW COLUMNS FROM d`, want},
		{"information_schema default", `SELECT COALESCE(column_default, 'none') FROM information_schema.columns WHERE table_name = 'd' AND column_name = 'c'`, "none"},
	})
}

// TestMySQLConvertAndInsertFunction: CONVERT(x, type), CONVERT(x USING cs)
// and the INSERT(str, pos, len, newstr) string function were parse errors.
func TestMySQLConvertAndInsertFunction(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, '42'), (2, 'Quadratic')`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"convert signed", `SELECT CONVERT('12', SIGNED) + 1, CONVERT(3.7, UNSIGNED INTEGER)`, "13|4"},
		{"convert decimal", `SELECT CONVERT('1.256', DECIMAL(10, 2))`, "1.26"},
		{"convert using", `SELECT CONVERT(s USING utf8mb4) FROM t WHERE id = 2`, "Quadratic"},
		{"convert in where", `SELECT id FROM t WHERE CONVERT(s, SIGNED) = 42`, "1"},
		{"insert", `SELECT INSERT('Quadratic', 3, 4, 'What'), INSERT(s, -1, 4, 'x') FROM t WHERE id = 2`, "QuWhattic|Quadratic"},
		{"insert to end", `SELECT INSERT('Quadratic', 3, 100, 'What'), INSERT('abc', 2, 0, 'XY'), INSERT('abc', 1, 1, NULL)`, "QuWhat|aXYbc|NULL"},
		{"insert statement still parses", `SELECT COUNT(*) FROM t`, "2"},
	})
	mustExec(t, db, ctx, `INSERT INTO t (id, s) VALUES (3, INSERT('abc', 2, 1, 'Z'))`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"insert in values", `SELECT s FROM t WHERE id = 3`, "aZc"},
	})
}
