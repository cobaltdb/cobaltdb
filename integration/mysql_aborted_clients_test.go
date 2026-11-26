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

// Aborted_clients counts authenticated connections that end without
// COM_QUIT (killed, dropped, timed out), as MySQL does; it was always 0,
// so monitoring could not see applications leaking connections. A clean
// close (COM_QUIT) is not counted.
func TestMySQLAbortedClients(t *testing.T) {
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
	open := func() *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		return db
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin := open()
	defer admin.Close()
	aborted := func() int64 {
		t.Helper()
		var n string
		var v int64
		if err := admin.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Aborted_clients'").Scan(&n, &v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	before := aborted()

	clean := open()
	if err := clean.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	clean.Close() // COM_QUIT
	victim := open()
	defer victim.Close()
	var id int64
	if err := victim.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for aborted() == before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := aborted(); got != before+1 {
		t.Errorf("Aborted_clients went from %d to %d, want +1 (the killed connection only)", before, got)
	}
}
