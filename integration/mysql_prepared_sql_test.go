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

// DO and SQL-level prepared statements (PREPARE / EXECUTE ... USING /
// DEALLOCATE PREPARE), used by migration scripts for dynamic SQL and by
// DO GET_LOCK(...), failed to parse.
func TestMySQLPreparedSQLAndDo(t *testing.T) {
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
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(stmts ...string) {
		t.Helper()
		for _, s := range stmts {
			if _, err := conn.ExecContext(ctx, s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
	}
	exec(
		"CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))",
		"PREPARE ins FROM 'INSERT INTO t VALUES (?, ?)'",
		"SET @id = 1, @v = 'one'",
		"EXECUTE ins USING @id, @v",
		"SET @id = 2, @v = 'two'",
		"EXECUTE ins USING @id, @v",
		// Dynamic SQL built in a variable, as migration scripts do.
		"SET @ddl = CONCAT('ALTER TABLE t ADD COLUMN ', 'n', ' INT DEFAULT 7')",
		"PREPARE ddl FROM @ddl",
		"EXECUTE ddl",
		"DEALLOCATE PREPARE ddl",
		"PREPARE sel FROM 'SELECT v, n FROM t WHERE id > ? ORDER BY id'",
		"SET @min = 0",
		"DO GET_LOCK('migration', 5), 1 + 1",
	)
	rows, err := conn.QueryContext(ctx, "EXECUTE sel USING @min")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var v string
		var n int
		if err := rows.Scan(&v, &n); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s:%d", v, n))
	}
	rows.Close()
	if strings.Join(got, ",") != "one:7,two:7" {
		t.Errorf("EXECUTE sel: %v", got)
	}
	// DO took the named lock for this session.
	var holder sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT IS_USED_LOCK('migration')").Scan(&holder); err != nil || !holder.Valid {
		t.Errorf("DO GET_LOCK: lock holder %v, %v", holder, err)
	}
	exec("DROP PREPARE sel")
	for _, bad := range []struct{ sql, want string }{
		{"EXECUTE sel USING @min", "Unknown prepared statement"},
		{"EXECUTE ins USING @id", "Error 1210 (HY000): Incorrect arguments to EXECUTE"},
		{"DEALLOCATE PREPARE nope", "Unknown prepared statement"},
		{"PREPARE bad FROM 'SELEC 1'", "Error 1064 (42000): You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC 1' at line 1"},
		{"PREPARE bad FROM @nope", "Error 1064 (42000): You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'NULL' at line 1"},
	} {
		if _, err := conn.ExecContext(ctx, bad.sql); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%s: %v, want %q", bad.sql, err, bad.want)
		}
	}
	// Prepared statements belong to their session.
	if _, err := db.ExecContext(ctx, "EXECUTE ins USING @id, @v"); err == nil {
		t.Error("another connection executed this session's prepared statement")
	}
}

// TestExecuteRecordsRowCount pins MySQL 8.4's ROW_COUNT() after EXECUTE:
// the executed statement's count (2 for an UPDATE of two rows, -1 for a
// SELECT); EXECUTE itself recorded -1 over it.
func TestExecuteRecordsRowCount(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY, x INT)")
	mustExec(t, db, ctx, "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)")
	mustExec(t, db, ctx, "PREPARE s5 FROM 'UPDATE p SET x = x + ? WHERE id IN (?, ?)'")
	mustExec(t, db, ctx, "SET @inc = 1, @a = 1, @b = 2")
	mustExec(t, db, ctx, "EXECUTE s5 USING @inc, @a, @b")
	if got := rowsToStr(t, db, ctx, "SELECT ROW_COUNT()"); got != "2" {
		t.Errorf("ROW_COUNT() after EXECUTE of UPDATE = %s, want 2", got)
	}
	mustExec(t, db, ctx, "PREPARE s6 FROM 'SELECT COUNT(*) FROM p'")
	if got := rowsToStr(t, db, ctx, "EXECUTE s6"); got != "3" {
		t.Errorf("EXECUTE s6 = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT ROW_COUNT()"); got != "-1" {
		t.Errorf("ROW_COUNT() after EXECUTE of SELECT = %s, want -1", got)
	}
}
