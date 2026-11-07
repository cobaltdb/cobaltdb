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

// Temporary tables belong to their session, as in MySQL. They were
// catalog tables shared by every connection and kept until restart: a
// second connection's CREATE TEMPORARY TABLE t failed, one over a
// permanent table t failed, and DROP TEMPORARY TABLE t dropped the
// permanent table t.
func TestTemporaryTablesAreSessionScoped(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0) // a released connection is closed, ending its session
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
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
	one := func(c *sql.Conn, q string) string {
		t.Helper()
		var s sql.NullString
		if err := c.QueryRowContext(ctx, q).Scan(&s); err != nil {
			return "error: " + err.Error()
		}
		return s.String
	}
	exec(c1, "CREATE TABLE a (id INT PRIMARY KEY, v INT)")
	exec(c1, "INSERT INTO a VALUES (1, 10), (2, 20)")
	// A temporary table shadows the permanent one in its session only.
	exec(c1, "CREATE TEMPORARY TABLE a (z INT)")
	exec(c1, "INSERT INTO a VALUES (7)")
	if got := one(c1, "SELECT SUM(a.z) FROM a"); got != "7" {
		t.Errorf("session 1 reads its temporary a: %s", got)
	}
	if got := one(c2, "SELECT SUM(v) FROM a"); got != "30" {
		t.Errorf("session 2 reads the permanent a: %s", got)
	}
	// Each session has its own temporary table of a name.
	exec(c1, "CREATE TEMPORARY TABLE tmp (x INT)")
	exec(c2, "CREATE TEMPORARY TABLE tmp (x INT)")
	exec(c1, "INSERT INTO tmp VALUES (1), (2)")
	exec(c2, "INSERT INTO tmp VALUES (5)")
	if got := one(c1, "SELECT SUM(x) FROM tmp"); got != "3" {
		t.Errorf("session 1 tmp: %s", got)
	}
	if got := one(c2, "SELECT SUM(x) FROM tmp"); got != "5" {
		t.Errorf("session 2 tmp: %s", got)
	}
	// Prepared statements (COM_STMT_PREPARE/EXECUTE) see them too.
	var x int
	if err := c2.QueryRowContext(ctx, "SELECT x FROM tmp WHERE x = ?", 5).Scan(&x); err != nil || x != 5 {
		t.Errorf("prepared SELECT on tmp: %d, %v", x, err)
	}
	if _, err := c2.ExecContext(ctx, "INSERT INTO tmp VALUES (?)", 0); err != nil {
		t.Errorf("prepared INSERT into tmp: %v", err)
	}
	var tn, ddl string
	if err := c2.QueryRowContext(ctx, "SHOW CREATE TABLE tmp").Scan(&tn, &ddl); err != nil ||
		tn != "tmp" || !strings.HasPrefix(ddl, "CREATE TEMPORARY TABLE `tmp` (") {
		t.Errorf("SHOW CREATE TABLE tmp = %q, %q, %v", tn, ddl, err)
	}
	// SHOW TABLES lists no temporary table.
	if got := one(c1, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"); got != "1" {
		t.Errorf("information_schema.TABLES rows: %s", got)
	}
	// DROP TEMPORARY TABLE drops the temporary table, never the permanent one.
	exec(c1, "DROP TEMPORARY TABLE a")
	if _, err := c1.ExecContext(ctx, "DROP TEMPORARY TABLE a"); err == nil || !strings.Contains(err.Error(), "1051") {
		t.Errorf("second DROP TEMPORARY TABLE a: %v", err)
	}
	exec(c1, "DROP TEMPORARY TABLE IF EXISTS a")
	if got := one(c1, "SELECT COUNT(*) FROM a"); got != "2" {
		t.Errorf("permanent a after DROP TEMPORARY: %s", got)
	}
	// Session 1's temporary tables go away with it.
	exec(c1, "CREATE TEMPORARY TABLE t2 AS SELECT id FROM a")
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		left := 0
		for _, name := range edb.Tables() {
			if engine.IsTemporaryTableName(name) {
				left++
			}
		}
		if left == 1 { // session 2's tmp
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("temporary tables left after session 1 ended: %v", edb.Tables())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := one(c2, "SELECT SUM(x) FROM tmp"); got != "5" {
		t.Errorf("session 2 tmp after session 1 ended: %s", got)
	}
}
