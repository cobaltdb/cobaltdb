package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// A parenthesized join on the right of a LEFT JOIN, as Sequelize writes a
// belongsToMany include: x LEFT JOIN (a INNER JOIN b ON c1) ON c2. It
// failed to parse; flattening it would drop the rows whose a has no b.
// The expected rows were produced by MySQL 8.4.
func TestNestedJoinGroups(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		`CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE p (id INTEGER PRIMARY KEY, uid INTEGER, title TEXT)`,
		`CREATE TABLE pt (pid INTEGER, tid INTEGER)`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)`,
		`INSERT INTO u VALUES (1,'ann'),(2,'bob'),(3,'cid')`,
		`INSERT INTO p VALUES (10,1,'tagged'),(11,1,'untagged'),(12,2,'two tags')`,
		`INSERT INTO t VALUES (100,'news'),(101,'tech')`,
		`INSERT INTO pt VALUES (10,100),(12,100),(12,101),(11,999)`,
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"sequelize include", "SELECT u.id, p.id AS pid, `p->t`.name AS tag FROM u LEFT OUTER JOIN p ON u.id = p.uid " +
			"LEFT OUTER JOIN (pt AS `p->t->pt` INNER JOIN t AS `p->t` ON `p->t`.id = `p->t->pt`.tid) ON p.id = `p->t->pt`.pid " +
			"ORDER BY u.id, p.id, tag", "1|10|news;1|11|NULL;2|12|news;2|12|tech;3|NULL|NULL"},
		{"unaliased column name", "SELECT x.name FROM u LEFT JOIN p ON u.id = p.uid LEFT JOIN (pt JOIN t AS x ON x.id = pt.tid) ON p.id = pt.pid WHERE u.id = 1 ORDER BY p.id", "news;NULL"},
		{"nested groups", "SELECT COUNT(*) FROM u LEFT JOIN (p INNER JOIN (pt INNER JOIN t ON t.id = pt.tid) ON pt.pid = p.id) ON p.uid = u.id", "4"},
		{"nested group columns", "SELECT u.id, t.name FROM u LEFT JOIN (p INNER JOIN (pt INNER JOIN t ON t.id = pt.tid) ON pt.pid = p.id) ON p.uid = u.id ORDER BY u.id, t.name", "1|news;2|news;2|tech;3|NULL"},
		{"group first in FROM", "SELECT COUNT(*) FROM (pt JOIN t ON t.id = pt.tid) JOIN p ON p.id = pt.pid", "3"},
	})
	if got := rowsToStr(t, db, ctx, "SELECT u.id FROM u LEFT JOIN (p JOIN t ON t.id = p.id) ON p.uid = u.id"); !strings.Contains(got, "1") {
		t.Errorf("group without matches: %s", got)
	}
}

// ORM DDL and results over the MySQL protocol: Sequelize's CHAR(36)
// BINARY, dropping and re-adding an unnamed foreign key by the name
// information_schema reports (sync({alter: true})), DECIMAL columns sent
// as NEWDECIMAL strings with their scale, and JSON columns typed as JSON in
// joined results.
func TestORMDDLAndResultTypes(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE users (id INT PRIMARY KEY, uid CHAR(36) BINARY, balance DECIMAL(10,2), prefs JSON)",
		"CREATE TABLE posts (id INT PRIMARY KEY, user_id INT, FOREIGN KEY (user_id) REFERENCES users (id))",
		"INSERT INTO users VALUES (1, 'u-1', 2.5, '{\"a\": 1}'), (2, 'u-2', -0.004, NULL)",
		"INSERT INTO posts VALUES (10, 1)",
		"ALTER TABLE posts DROP FOREIGN KEY posts_ibfk_1",
		"ALTER TABLE posts ADD FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	var fk string
	if err := db.QueryRowContext(ctx, "SELECT CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE TABLE_NAME = 'posts' AND DELETE_RULE = 'CASCADE'").Scan(&fk); err != nil || fk != "posts_ibfk_1" {
		t.Errorf("re-added foreign key: %q, %v", fk, err)
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE posts DROP FOREIGN KEY posts_ibfk_9"); err == nil {
		t.Error("dropped a foreign key that does not exist")
	}

	for _, q := range []string{"SELECT balance, prefs FROM users u JOIN posts p ON p.user_id = u.id", "SELECT balance, prefs FROM users WHERE id = ?"} {
		var args []interface{}
		if strings.Contains(q, "?") {
			args = append(args, 1) // binary protocol
		}
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		types, _ := rows.ColumnTypes()
		if got := types[0].DatabaseTypeName() + "," + types[1].DatabaseTypeName(); got != "DECIMAL,JSON" {
			t.Errorf("%s: column types %s, want DECIMAL,JSON", q, got)
		}
		if _, scale, ok := types[0].DecimalSize(); !ok || scale != 2 {
			t.Errorf("%s: DECIMAL scale %d, %v", q, scale, ok)
		}
		rows.Next()
		var balance, prefs string
		if err := rows.Scan(&balance, &prefs); err != nil || balance != "2.50" {
			t.Errorf("%s: balance %q, %v", q, balance, err)
		}
		rows.Close()
	}
	var b string
	if err := db.QueryRowContext(ctx, "SELECT balance FROM users WHERE id = 2").Scan(&b); err != nil || b != "0.00" {
		t.Errorf("rounded negative zero: %q, %v", b, err)
	}
}

// A prepared COUNT(*) whose WHERE calls a function on a parameter failed
// at PREPARE: the prepare probe runs the statement with NULL parameters and
// LIMIT 0, and the COUNT(*) fast path evaluated the WHERE anyway, where
// JSON_EXTRACT(doc, NULL) was an error (MySQL returns NULL). GORM's
// datatypes.JSONQuery(...).HasKey(...) count hit it.
func TestPreparedCountWithFunctionOnParameter(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE users (id INT PRIMARY KEY, meta JSON)",
		`INSERT INTO users VALUES (1, '{"vip": true}'), (2, '{}'), (3, NULL)`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM users WHERE JSON_EXTRACT(meta, ?) IS NOT NULL", "$.vip").Scan(&n); err != nil || n != 1 {
		t.Errorf("prepared count: %d, %v", n, err)
	}
	var v sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT JSON_EXTRACT(meta, NULL) FROM users WHERE id = 1").Scan(&v); err != nil || v.Valid {
		t.Errorf("JSON_EXTRACT with a NULL path: %v, %v", v, err)
	}
}
