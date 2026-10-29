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

// MySQL connections get MySQL's transaction rules. SET autocommit = 0 (the
// default of Python's DB-API drivers) was ignored, so every write committed
// at once and the application's ROLLBACK could not undo it; and ROLLBACK or
// COMMIT without a transaction failed ("no transaction in progress"), which
// makes connection pools discard the connection they reset with ROLLBACK.
func TestMySQLAutocommitAndTransactionRules(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	exec := func(c *sql.Conn, q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	count := func(c *sql.Conn) int {
		t.Helper()
		var n int
		if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM acct").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	expect := func(step string, c *sql.Conn, want int) {
		t.Helper()
		if got := count(c); got != want {
			t.Fatalf("%s: %d rows, want %d", step, got, want)
		}
	}

	exec(c1, "CREATE TABLE acct (id INTEGER PRIMARY KEY, v INTEGER)")
	exec(c1, "COMMIT")   // no transaction: a no-op
	exec(c1, "ROLLBACK") // likewise

	exec(c1, "SET AUTOCOMMIT = 0")
	var ac int
	if err := c1.QueryRowContext(ctx, "SELECT @@autocommit").Scan(&ac); err != nil || ac != 0 {
		t.Fatalf("@@autocommit = %d, %v; want 0", ac, err)
	}
	exec(c1, "INSERT INTO acct VALUES (1, 10)")
	expect("uncommitted insert, other connection", c2, 0)
	expect("uncommitted insert, own connection", c1, 1)
	exec(c1, "ROLLBACK")
	expect("after ROLLBACK", c1, 0)
	expect("after ROLLBACK, other connection", c2, 0)

	exec(c1, "INSERT INTO acct VALUES (2, 20)")
	exec(c1, "UPDATE acct SET v = v + 1 WHERE id = 2")
	exec(c1, "COMMIT")
	expect("after COMMIT", c2, 1)

	exec(c1, "INSERT INTO acct VALUES (3, 30)")
	expect("before autocommit on", c2, 1)
	exec(c1, "SET @@session.autocommit = ON") // commits the open transaction
	expect("after autocommit on", c2, 2)

	// With autocommit on, BEGIN inside a transaction commits it first.
	exec(c1, "BEGIN")
	exec(c1, "INSERT INTO acct VALUES (4, 40)")
	exec(c1, "START TRANSACTION")
	exec(c1, "INSERT INTO acct VALUES (5, 50)")
	exec(c1, "ROLLBACK")
	expect("after BEGIN inside a transaction", c2, 3)

	// database/sql transactions keep working on top.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO acct VALUES (6, 60)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	expect("after Tx.Rollback", c2, 3)
}
