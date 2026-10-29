package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// CURRENT_USER() and USER() were the constant root@localhost; they report
// the connection's account and client host.
func TestMySQLCurrentUser(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("alice", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("alice", "", "", []string{"SELECT"}); err != nil {
		t.Fatal(err)
	}
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	srv.SetAuthenticator(a)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("alice:Str0ng-Pass-word!@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var current, user, plain string
	if err := db.QueryRowContext(ctx, "SELECT CURRENT_USER(), USER(), CURRENT_USER").Scan(&current, &user, &plain); err != nil {
		t.Fatal(err)
	}
	if current != "alice@%" || user != "alice@127.0.0.1" || plain != "alice@%" {
		t.Errorf("CURRENT_USER() %q, USER() %q, CURRENT_USER %q", current, user, plain)
	}
}
