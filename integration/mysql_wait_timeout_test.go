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

// The MySQL server closed a connection after 5 idle minutes while
// @@wait_timeout reported 28800, so connections an application's pool kept
// idle failed after a quiet period. The idle limit is now wait_timeout
// (default 8 hours, SetWaitTimeout), and @@wait_timeout reports it.
func TestMySQLWaitTimeout(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn := func() *sql.Conn {
		db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	c := conn()
	var secs int64
	if err := c.QueryRowContext(ctx, "SELECT @@wait_timeout").Scan(&secs); err != nil || secs != 28800 {
		t.Fatalf("default @@wait_timeout = %d, %v; want 28800", secs, err)
	}

	if err := srv.SetWaitTimeout(0); err == nil {
		t.Fatal("wait_timeout 0 accepted")
	}
	if err := srv.SetWaitTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	c = conn()
	if err := c.QueryRowContext(ctx, "SELECT @@session.wait_timeout").Scan(&secs); err != nil || secs != 1 {
		t.Fatalf("@@wait_timeout = %d, %v; want 1", secs, err)
	}
	time.Sleep(2500 * time.Millisecond)
	if err := c.QueryRowContext(ctx, "SELECT 1").Scan(&secs); err == nil {
		t.Fatal("a connection idle past wait_timeout stayed open")
	}
}
