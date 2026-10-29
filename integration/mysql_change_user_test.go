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

// Server description variables that MySQL Shell, monitoring and
// replication tools read were NULL (MySQL Shell refused to connect:
// "get_string(0): field is NULL" on session_track_system_variables).
func TestServerDescriptionVariables(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	rows, err := db.Query(ctx, `SELECT @@hostname, @@port, @@server_id, @@server_uuid, @@version_compile_os,
		@@protocol_version, @@default_storage_engine, @@innodb_version, @@gtid_mode, @@log_bin,
		@@SESSION.session_track_system_variables, @@have_ssl`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	vals := make([]interface{}, 12)
	ptrs := make([]interface{}, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if !rows.Next() || rows.Scan(ptrs...) != nil {
		t.Fatal("no row")
	}
	for i, v := range vals {
		if v == nil {
			t.Errorf("variable %d is NULL", i)
		}
	}
	if vals[1] != int64(3306) || vals[2] != int64(1) || vals[5] != int64(10) || vals[6] != "InnoDB" || vals[8] != "OFF" {
		t.Errorf("values: %v", vals)
	}
	if uuid, _ := vals[3].(string); len(uuid) != 36 {
		t.Errorf("server_uuid %q", uuid)
	}
	if got := rowsToStr(t, db, ctx, `SELECT COUNT(*) FROM information_schema.GLOBAL_VARIABLES WHERE VARIABLE_NAME IN ('server_uuid', 'hostname', 'gtid_mode')`); got != "3" {
		t.Errorf("SHOW VARIABLES lists them: %s", got)
	}
}
