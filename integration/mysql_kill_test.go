package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// KILL failed to parse and SHOW PROCESSLIST listed no connections, so a
// runaway query could not be stopped from another connection (and
// Connector/J's query timeouts, which send KILL QUERY, failed). KILL QUERY
// now cancels the connection's running statement, KILL CONNECTION closes
// it, and SHOW PROCESSLIST lists connections with their running statement.
func TestMySQLKillAndProcesslist(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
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

	if _, err := c1.ExecContext(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	sb.WriteString("INSERT INTO t VALUES ")
	for i := 0; i < 6000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d,%d)", i, i)
	}
	if _, err := c1.ExecContext(ctx, sb.String()); err != nil {
		t.Fatal(err)
	}
	var id1 int64
	if err := c1.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id1); err != nil {
		t.Fatal(err)
	}

	// 36 million join comparisons that match nothing: seconds of work,
	// long enough that the statement is still running when the KILL
	// arrives on a loaded machine (with 3000 rows it sometimes finished
	// first and the test saw it succeed).
	const slow = "SELECT COUNT(*) FROM t a JOIN t b ON a.v + b.v = -1"
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		var n int64
		done <- c1.QueryRowContext(ctx, slow).Scan(&n)
	}()

	// SHOW PROCESSLIST shows the statement while it runs.
	seen := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && !seen; {
		rows, err := c2.QueryContext(ctx, "SHOW FULL PROCESSLIST")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id, secs int64
			var user, host, command, state string
			var db, info sql.NullString
			if err := rows.Scan(&id, &user, &host, &db, &command, &secs, &state, &info); err != nil {
				t.Fatal(err)
			}
			if id == id1 && command == "Query" && info.String == slow {
				seen = true
			}
		}
		rows.Close()
	}
	if !seen {
		t.Fatal("SHOW FULL PROCESSLIST never listed the running statement")
	}
	if _, err := c2.ExecContext(ctx, fmt.Sprintf("KILL QUERY %d", id1)); err != nil {
		t.Fatalf("KILL QUERY: %v", err)
	}
	if err := <-done; err == nil {
		t.Fatal("the killed statement succeeded")
	}
	if time.Since(start) > 10*time.Second {
		t.Fatalf("the killed statement ran for %v", time.Since(start))
	}
	// The connection itself survives KILL QUERY.
	var one int
	if err := c1.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("after KILL QUERY: %d, %v", one, err)
	}

	if _, err := c2.ExecContext(ctx, "KILL 999999"); err == nil || !strings.Contains(err.Error(), "Unknown thread id") {
		t.Fatalf("KILL of an unknown id: %v", err)
	}
	if _, err := c2.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id1)); err != nil {
		t.Fatalf("KILL CONNECTION: %v", err)
	}
	if err := c1.QueryRowContext(ctx, "SELECT 1").Scan(&one); err == nil {
		t.Fatal("the killed connection still answers")
	}
}

// With authentication, a user sees and kills only their own connections;
// an admin sees and kills all of them.
func TestMySQLKillPermissions(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	for _, u := range []struct {
		name  string
		admin bool
	}{{"root", true}, {"alice", false}, {"bob", false}} {
		if err := a.CreateUser(u.name, "Str0ng-Pass-word!", u.admin); err != nil {
			t.Fatal(err)
		}
		if !u.admin {
			if err := a.GrantPermission(u.name, "", "", []string{"SELECT"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	srv.SetAuthenticator(a)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func(user string) (*sql.DB, *sql.Conn, int64) {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:Str0ng-Pass-word!@tcp(%s)/?timeout=3s&readTimeout=5s", user, srv.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := c.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
			t.Fatal(err)
		}
		return db, c, id
	}
	rootDB, root, _ := open("root")
	defer rootDB.Close()
	aliceDB, alice, aliceID := open("alice")
	defer aliceDB.Close()
	bobDB, bob, bobID := open("bob")
	defer bobDB.Close()

	users := func(c *sql.Conn) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, "SHOW PROCESSLIST")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var id, secs int64
			var user, host, command, state string
			var db, info sql.NullString
			if err := rows.Scan(&id, &user, &host, &db, &command, &secs, &state, &info); err != nil {
				t.Fatal(err)
			}
			out = append(out, user)
		}
		return strings.Join(out, ",")
	}
	if got := users(alice); got != "alice" {
		t.Errorf("alice sees %q, want only alice", got)
	}
	if got := users(root); got != "root,alice,bob" {
		t.Errorf("root sees %q, want root,alice,bob", got)
	}
	if _, err := alice.ExecContext(ctx, fmt.Sprintf("KILL %d", bobID)); err == nil || !strings.Contains(err.Error(), "not owner") {
		t.Errorf("alice killing bob's connection: %v, want not owner", err)
	}
	if _, err := root.ExecContext(ctx, fmt.Sprintf("KILL %d", bobID)); err != nil {
		t.Errorf("root killing bob's connection: %v", err)
	}
	var one int
	if err := bob.QueryRowContext(ctx, "SELECT 1").Scan(&one); err == nil {
		t.Error("bob's killed connection still answers")
	}
	if _, err := alice.ExecContext(ctx, fmt.Sprintf("KILL QUERY %d", aliceID)); err != nil {
		t.Errorf("alice killing her own idle statement: %v", err)
	}
}
