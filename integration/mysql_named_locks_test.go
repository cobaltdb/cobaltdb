package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// GET_LOCK and the other named-lock functions failed with "unknown
// function", so migration tools that take an advisory lock first (Rails,
// Flyway, golang-migrate) could not run. Locks belong to the connection,
// are re-entrant, are waited for up to the timeout and are released when
// the connection ends. CONNECTION_ID() returned 1 on every connection.
func TestMySQLNamedLocks(t *testing.T) {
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
	dsn := fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr())
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn := func() *sql.Conn {
		t.Helper()
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c1, c2 := conn(), conn()
	defer c1.Close()
	defer c2.Close()
	val := func(c *sql.Conn, q string, args ...interface{}) interface{} {
		t.Helper()
		var v sql.NullInt64
		if err := c.QueryRowContext(ctx, q, args...).Scan(&v); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if !v.Valid {
			return nil
		}
		return v.Int64
	}
	check := func(c *sql.Conn, q string, want interface{}, args ...interface{}) {
		t.Helper()
		if got := val(c, q, args...); got != want {
			t.Fatalf("%s %v = %v, want %v", q, args, got, want)
		}
	}

	id1, id2 := val(c1, "SELECT CONNECTION_ID()"), val(c2, "SELECT CONNECTION_ID()")
	if id1 == id2 {
		t.Fatalf("both connections report CONNECTION_ID() = %v", id1)
	}

	check(c1, "SELECT GET_LOCK('Migrate', 5)", int64(1))
	check(c2, "SELECT GET_LOCK('migrate', 0)", int64(0)) // names ignore case
	check(c2, "SELECT IS_FREE_LOCK('migrate')", int64(0))
	check(c2, "SELECT IS_USED_LOCK('migrate')", id1)
	check(c2, "SELECT RELEASE_LOCK('migrate')", int64(0))      // not its lock
	check(c1, "SELECT GET_LOCK(?, ?)", int64(1), "migrate", 1) // re-entrant, prepared
	check(c1, "SELECT RELEASE_LOCK('migrate')", int64(1))
	check(c2, "SELECT GET_LOCK('migrate', 0)", int64(0)) // still held once
	check(c1, "SELECT RELEASE_LOCK('migrate') AS released", int64(1))
	check(c1, "SELECT RELEASE_LOCK('migrate')", nil) // nobody holds it
	check(c2, "SELECT IS_FREE_LOCK('migrate')", int64(1))
	check(c2, "SELECT IS_USED_LOCK('migrate')", nil)

	// A waiter gets the lock when the holder releases it.
	check(c1, "SELECT GET_LOCK('job', 0)", int64(1))
	got := make(chan interface{}, 1)
	start := time.Now()
	go func() {
		var v sql.NullInt64
		_ = c2.QueryRowContext(ctx, "SELECT GET_LOCK('job', 10)").Scan(&v)
		got <- v.Int64
	}()
	time.Sleep(150 * time.Millisecond)
	check(c1, "SELECT RELEASE_LOCK('job')", int64(1))
	if v := <-got; v != int64(1) || time.Since(start) > 5*time.Second {
		t.Fatalf("waiting GET_LOCK = %v after %v", v, time.Since(start))
	}
	check(c2, "SELECT RELEASE_ALL_LOCKS()", int64(1))

	// A lock held by a connection that goes away is released.
	other, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	var v int64
	if err := other.QueryRowContext(ctx, "SELECT GET_LOCK('orphan', 0)").Scan(&v); err != nil || v != 1 {
		t.Fatalf("GET_LOCK on the other connection: %d, %v", v, err)
	}
	other.Close()
	check(c2, "SELECT GET_LOCK('orphan', 5)", int64(1))

	// The column is named like MySQL names it.
	rows, err := c1.QueryContext(ctx, "SELECT IS_FREE_LOCK('a'), GET_LOCK('b', 0) AS got")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	rows.Close()
	if len(cols) != 2 || cols[0] != "IS_FREE_LOCK('a')" || cols[1] != "got" {
		t.Fatalf("columns %q", cols)
	}
}
