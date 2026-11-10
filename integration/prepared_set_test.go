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

// OpenEMR sets the session zone with a prepared `SET time_zone = ?`; the
// SET's value was evaluated without the statement's parameters and every
// login failed with "placeholder index out of range".
func TestPreparedSetUsesParameters(t *testing.T) {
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
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "SET time_zone = ?", "+03:00"); err != nil {
		t.Fatalf("SET time_zone = ?: %v", err)
	}
	if _, err := db.ExecContext(ctx, "SET @a = ?, @b = ? + 1", "x", 41); err != nil {
		t.Fatalf("SET @a = ?, @b = ?: %v", err)
	}
	var tz, a string
	var b int64
	if err := db.QueryRowContext(ctx, "SELECT @@time_zone, @a, @b").Scan(&tz, &a, &b); err != nil {
		t.Fatal(err)
	}
	if tz != "+03:00" || a != "x" || b != 42 {
		t.Fatalf("got time_zone %q, @a %q, @b %d", tz, a, b)
	}
}
