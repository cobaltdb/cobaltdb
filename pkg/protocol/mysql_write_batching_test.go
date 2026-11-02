package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/go-sql-driver/mysql"
)

// writeCountingConn counts the Write calls made on the server side.
type writeCountingConn struct {
	net.Conn
	writes *atomic.Int64
}

func (c *writeCountingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// A result set was written with two write syscalls per row (header and
// payload): 80% of a 100-row range query's time in sysbench. A command's
// response is now written at once.
func TestMySQLResultSetIsWrittenInOneBatch(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := edb.Exec(ctx, "CREATE TABLE r (id INTEGER PRIMARY KEY, c TEXT)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := edb.Exec(ctx, "INSERT INTO r VALUES (?, ?)", i, fmt.Sprintf("row-%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewMySQLServer(edb, "8.0.36-CobaltDB")
	var writes atomic.Int64
	mysql.RegisterDialContext("countpipe", func(ctx context.Context, addr string) (net.Conn, error) {
		client, server := net.Pipe()
		go srv.handleConnection(&writeCountingConn{Conn: server, writes: &writes})
		return client, nil
	})
	db, err := sql.Open("mysql", "app@countpipe(x)/?timeout=3s&readTimeout=5s")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	for _, interpolate := range []bool{false, true} {
		var args []any
		q := "SELECT id, c FROM r WHERE id BETWEEN 1 AND 200"
		if interpolate {
			q = "SELECT id, c FROM r WHERE id BETWEEN ? AND ?" // binary protocol
			args = []any{1, 200}
		}
		before := writes.Load()
		rows, err := conn.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			var id int
			var c string
			if err := rows.Scan(&id, &c); err != nil {
				t.Fatal(err)
			}
			if c != fmt.Sprintf("row-%03d", id) {
				t.Fatalf("row %d = %q", id, c)
			}
			n++
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if n != 200 {
			t.Fatalf("%d rows, want 200", n)
		}
		// A prepared query is three commands (prepare, execute, close;
		// close has no response).
		if got := writes.Load() - before; got > 3 {
			t.Errorf("binary=%v: %d writes for a 200-row result, want one per command", interpolate, got)
		}
	}

	// A result past the 64 KiB batch is written in parts and arrives whole.
	var total, n int
	rows, err := conn.QueryContext(ctx, "SELECT REPEAT(c, 400) FROM r")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		total += len(v)
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if n != 200 || total != 200*7*400 {
		t.Fatalf("large result: %d rows, %d bytes", n, total)
	}
}
