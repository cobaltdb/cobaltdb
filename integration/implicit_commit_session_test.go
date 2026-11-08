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
)

// MySQL commits the open transaction before DDL (and TRUNCATE, LOCK
// TABLES, table maintenance), and the statement runs outside it. In a
// session the DDL joined the transaction instead: a ROLLBACK undid both
// the DDL and the writes before it, and the server kept reporting a
// transaction MySQL clients knew had ended - PHP's PDO then refused the
// next beginTransaction ("There is already an active transaction"),
// failing Drupal's install. A temporary table is not undone by ROLLBACK
// (the undo failed: "rollback removing table tt"). UNLOCK TABLES committed
// even without LOCK TABLES, which broke mysqldump --single-transaction
// (ROLLBACK TO SAVEPOINT sp: 1305). Expected values are
// MySQL 8.4's.
func TestSessionImplicitCommitBeforeDDL(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/ic.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/app?timeout=3s&readTimeout=20s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, q := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY)",
		"BEGIN", "INSERT INTO a VALUES (1)", "CREATE TABLE b (id INT)", "ROLLBACK",
		"SET autocommit = 0", "INSERT INTO a VALUES (2)", "ALTER TABLE a ADD COLUMN x INT",
		"INSERT INTO a (id) VALUES (3)", "ROLLBACK",
		"BEGIN", "INSERT INTO a (id) VALUES (4)", "CREATE TEMPORARY TABLE tt (id INT)", "ROLLBACK",
		"SET autocommit = 1",
		"BEGIN", "INSERT INTO a (id) VALUES (5)", "TRUNCATE TABLE b", "ROLLBACK",
		// UNLOCK TABLES without LOCK TABLES commits nothing (mysqldump
		// --single-transaction sends it inside its snapshot transaction).
		"START TRANSACTION WITH CONSISTENT SNAPSHOT", "INSERT INTO a (id) VALUES (6)", "UNLOCK TABLES",
		"SAVEPOINT sp", "ROLLBACK TO SAVEPOINT sp", "ROLLBACK",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := conn.QueryContext(ctx, "SELECT id FROM a ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(id))
	}
	rows.Close()
	if want := "1 2 5"; strings.Join(got, " ") != want {
		t.Errorf("rows = %q, want %q", strings.Join(got, " "), want)
	}
	var n int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM b").Scan(&n); err != nil {
		t.Errorf("table b created before the ROLLBACK is gone: %v", err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM tt").Scan(&n); err != nil {
		t.Errorf("temporary table gone after ROLLBACK: %v", err)
	}
}
