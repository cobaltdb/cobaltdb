package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

// A CALL that fails after its body returned a result set sends that result
// set first and then the error, as MySQL does; only the error was sent.
func TestMySQLCallSendsResultsBeforeError(t *testing.T) {
	db, err := engine.Open(":memory:", engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := NewMySQLServer(db, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, "CREATE PROCEDURE pfail() BEGIN SELECT 7 AS a; SELECT * FROM no_such_table; END"); err != nil {
		t.Fatal(err)
	}
	rows, err := c.QueryContext(ctx, "CALL pfail()")
	if err != nil {
		t.Fatalf("CALL failed before its first result set: %v", err)
	}
	got := ""
	for rows.Next() {
		var a int
		if err := rows.Scan(&a); err != nil {
			t.Fatal(err)
		}
		got += fmt.Sprint(a)
	}
	for rows.NextResultSet() {
		for rows.Next() {
		}
	}
	rerr := rows.Err()
	rows.Close()
	if got != "7" {
		t.Errorf("first result set = %q, want 7", got)
	}
	if rerr == nil || !strings.Contains(rerr.Error(), "1146") {
		t.Errorf("error after the result set = %v, want 1146", rerr)
	}
}
