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

// TestMySQLSessionVariables: SELECT @... was answered by the protocol with
// one hard-coded column picked by substring, so the multi-variable query
// MySQL Connector/J sends on connect got one column back, @@session.x
// failed in the engine, and SELECT @v ignored what SET @v stored.
func TestMySQLSessionVariables(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("admin@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	query := func(c *sql.Conn, q string) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q)
		if err != nil {
			return "ERR: " + err.Error()
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		out := []string{strings.Join(cols, ",")}
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "SCANERR: " + err.Error()
			}
			var cells []string
			for _, v := range vals {
				if v.Valid {
					cells = append(cells, v.String)
				} else {
					cells = append(cells, "NULL")
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		if err := rows.Err(); err != nil {
			return "ROWSERR: " + err.Error()
		}
		return strings.Join(out, ";")
	}

	for _, stmt := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
		"INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		"SET @x = 2",
		"SET @s = 'Hello World', @n = NULL, @f = 2.5",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT @@session.auto_increment_increment AS auto_increment_increment, @@character_set_client, @@max_allowed_packet, @@version",
			"auto_increment_increment,@@character_set_client,@@max_allowed_packet,@@version;1|utf8mb4|67108864|8.0.0-CobaltDB-Test"},
		{"SELECT @@version_comment LIMIT 1", "@@version_comment;CobaltDB"},
		{"SELECT @@GLOBAL.sql_mode, @@foreign_key_checks", "@@GLOBAL.sql_mode,@@foreign_key_checks;ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION|1"},
		{"SELECT @x, @x + 1, @s, @n, @f, @unset", "@x,@x + 1,@s,@n,@f,@unset;2|3|Hello World|NULL|2.5|NULL"},
		{"SELECT id, name FROM t WHERE id > @x ORDER BY id", "id,name;3|c"},
	} {
		if got := query(conn, tc.sql); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.sql, got, tc.want)
		}
	}

	// User variables belong to the connection.
	other, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if got, want := query(other, "SELECT @x"), "@x;NULL"; got != want {
		t.Errorf("other connection: got %q, want %q", got, want)
	}
}

// TestMySQLSessionFunctions: LAST_INSERT_ID() and ROW_COUNT() were unknown
// functions, and DATABASE() returned the constant "database" whatever the
// client connected to or selected with USE.
func TestMySQLSessionFunctions(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("admin@tcp(%s)/myapp?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	scalar := func(q string) string {
		t.Helper()
		var v sql.NullString
		if err := conn.QueryRowContext(ctx, q).Scan(&v); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if !v.Valid {
			return "NULL"
		}
		return v.String
	}
	exec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got := scalar("SELECT DATABASE()"); got != "myapp" {
		t.Errorf("DATABASE() = %s, want myapp", got)
	}
	exec("CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT, v INTEGER)")
	exec("INSERT INTO t (v) VALUES (1), (2), (3)")
	exec("INSERT INTO t (v) VALUES (4)")
	if got := scalar("SELECT LAST_INSERT_ID()"); got != "4" {
		t.Errorf("LAST_INSERT_ID() = %s, want 4", got)
	}
	exec("UPDATE t SET v = v + 1 WHERE id <= 2")
	if got := scalar("SELECT ROW_COUNT()"); got != "2" {
		t.Errorf("ROW_COUNT() = %s, want 2", got)
	}
	// A statement that generates no id leaves LAST_INSERT_ID() alone.
	if got := scalar("SELECT LAST_INSERT_ID()"); got != "4" {
		t.Errorf("LAST_INSERT_ID() after UPDATE = %s, want 4", got)
	}
	exec("USE other")
	if got := scalar("SELECT SCHEMA()"); got != "other" {
		t.Errorf("SCHEMA() after USE = %s, want other", got)
	}

	// FOUND_ROWS() was an unknown function: it is the row count of the
	// previous SELECT, ignoring LIMIT when that SELECT had
	// SQL_CALC_FOUND_ROWS (the pagination pattern of WordPress and other
	// older applications).
	exec("INSERT INTO t (v) VALUES (10), (11), (12)")
	if got := scalar("SELECT FOUND_ROWS()"); got != "1" { // SELECT SCHEMA() returned one row
		t.Errorf("FOUND_ROWS() = %s, want 1", got)
	}
	if got := scalar("SELECT SQL_CALC_FOUND_ROWS id FROM t WHERE v > 1 ORDER BY id LIMIT 2"); got != "1" {
		t.Errorf("first page = %s, want 1", got)
	}
	if got := scalar("SELECT FOUND_ROWS()"); got != "7" {
		t.Errorf("FOUND_ROWS() after SQL_CALC_FOUND_ROWS = %s, want 7", got)
	}
	rows, err := conn.QueryContext(ctx, "SELECT id FROM t WHERE v >= 10 LIMIT 1, 5")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if got := scalar("SELECT FOUND_ROWS()"); got != "2" {
		t.Errorf("FOUND_ROWS() without SQL_CALC_FOUND_ROWS = %s, want 2", got)
	}
}
