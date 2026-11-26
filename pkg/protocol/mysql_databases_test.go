package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

// startMultiDatabaseServer serves a data directory in multi-database mode.
func startMultiDatabaseServer(t *testing.T, dir string) (*MySQLServer, *engine.DB, *Databases) {
	t.Helper()
	def, err := engine.Open(filepath.Join(dir, "cobalt.cb"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	dbs, err := NewDatabases(def, filepath.Join(dir, "databases"), func(path string) (*engine.DB, error) {
		return engine.Open(path, engine.DefaultOptions())
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := NewMySQLServer(def, "8.0.36-CobaltDB")
	srv.SetDatabases(dbs)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	return srv, def, dbs
}

// In multi-database mode each database has its own tables: one
// engine database served every name before, so two applications on one
// server shared tables and DROP DATABASE of one dropped the other's
// objects. Names behave as in MySQL: USE and the handshake select a
// database, an unknown one is 1049, CREATE of an existing one 1007, DROP
// of a missing one 1008; databases persist across restarts.
func TestMultiDatabaseIsolation(t *testing.T) {
	dir := t.TempDir()
	srv, def, dbs := startMultiDatabaseServer(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	open := func(database string) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/%s?timeout=3s&readTimeout=10s&multiStatements=true", srv.Addr(), database))
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		return db
	}
	root := open("")
	mustExec := func(db *sql.DB, q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	queryString := func(db *sql.DB, q string) string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return "ERR:" + err.Error()
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		return strings.Join(out, ",")
	}
	mustExec(root, "CREATE TABLE base (id INT PRIMARY KEY)")
	mustExec(root, "CREATE DATABASE app1")
	mustExec(root, "CREATE DATABASE IF NOT EXISTS app2")
	if _, err := root.ExecContext(ctx, "CREATE DATABASE app1"); err == nil || !strings.Contains(err.Error(), "1007") {
		t.Errorf("CREATE DATABASE app1 again: %v, want 1007", err)
	}
	a1, a2 := open("app1"), open("app2")
	mustExec(a1, "CREATE TABLE t (v VARCHAR(10))")
	mustExec(a1, "INSERT INTO t VALUES ('one')")
	mustExec(a2, "CREATE TABLE t (v VARCHAR(10))")
	mustExec(a2, "INSERT INTO t VALUES ('two'), ('three')")
	for db, want := range map[*sql.DB]string{a1: "one", a2: "three,two"} {
		if got := queryString(db, "SELECT v FROM t ORDER BY v"); got != want {
			t.Errorf("t: %s, want %s", got, want)
		}
	}
	if got := queryString(root, "SHOW TABLES"); got != "base" {
		t.Errorf("default database tables: %s", got)
	}
	if got := queryString(a1, "SHOW DATABASES"); got != "app1,app2,cobaltdb,information_schema" {
		t.Errorf("SHOW DATABASES: %s", got)
	}
	// USE switches the session's database.
	if got := queryString(root, "USE app2; SELECT COUNT(*) FROM t"); got != "2" {
		t.Errorf("after USE app2: %s", got)
	}
	if got := queryString(open("nosuch"), "SELECT 1"); !strings.Contains(got, "1049") {
		t.Errorf("unknown database: %s", got)
	}
	// DROP DATABASE removes only that database.
	mustExec(a1, "DROP DATABASE app2")
	if _, err := a1.ExecContext(ctx, "DROP DATABASE app2"); err == nil || !strings.Contains(err.Error(), "1008") {
		t.Errorf("DROP DATABASE app2 again: %v, want 1008", err)
	}
	mustExec(a1, "DROP DATABASE IF EXISTS app2")
	if got := queryString(a1, "SELECT v FROM t"); got != "one" {
		t.Errorf("app1 after dropping app2: %s", got)
	}
	for _, db := range []*sql.DB{root, a1, a2} {
		_ = db.Close()
	}
	_ = srv.Close()
	if err := dbs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := def.Close(); err != nil {
		t.Fatal(err)
	}

	// After a restart the databases are still there.
	srv, def, dbs = startMultiDatabaseServer(t, dir)
	defer func() { _ = srv.Close(); _ = dbs.Close(); _ = def.Close() }()
	a1 = open("app1")
	defer a1.Close()
	if got := queryString(a1, "SELECT v FROM t"); got != "one" {
		t.Errorf("app1 after restart: %s", got)
	}
	if got := queryString(a1, "SHOW DATABASES"); got != "app1,cobaltdb,information_schema" {
		t.Errorf("SHOW DATABASES after restart: %s", got)
	}
}

// A database's CREATE DATABASE and ALTER DATABASE character set options
// set the collation of its tables created without their own, as in MySQL,
// also when ALTER DATABASE names another database than the connection's.
func TestMultiDatabaseDefaultCollation(t *testing.T) {
	srv, def, dbs := startMultiDatabaseServer(t, t.TempDir())
	defer func() { _ = srv.Close(); _ = dbs.Close(); _ = def.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE DATABASE one DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
		"CREATE DATABASE two",
		"USE one",
		"ALTER DATABASE two CHARACTER SET utf8 COLLATE utf8_unicode_ci",
		"CREATE TABLE t1 (s VARCHAR(5))",
		"USE two",
		"CREATE TABLE t2 (s VARCHAR(5))",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 't2'": "utf8mb3_unicode_ci",
		"SELECT @@collation_database": "utf8mb3_unicode_ci",
	} {
		var got string
		if err := conn.QueryRowContext(ctx, q).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", q, got, err, want)
		}
	}
	if _, err := conn.ExecContext(ctx, "USE one"); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := conn.QueryRowContext(ctx, "SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 't1'").Scan(&got); err != nil || got != "utf8mb4_unicode_ci" {
		t.Errorf("t1 collation = %q, %v; want utf8mb4_unicode_ci", got, err)
	}
	if _, err := conn.ExecContext(ctx, "ALTER DATABASE nosuch COLLATE utf8mb4_bin"); err == nil || !strings.Contains(err.Error(), "1049") {
		t.Errorf("ALTER DATABASE nosuch: %v, want 1049", err)
	}
}
