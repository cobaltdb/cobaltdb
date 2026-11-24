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

// With sql_mode NO_BACKSLASH_ESCAPES a backslash in a string literal is
// itself and LIKE has no default escape character, as in MySQL 8.4; the
// mode was accepted but literals kept reading \n as a newline.
func TestNoBackslashEscapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	ctx := engine.WithSession(context.Background(), sess)
	if got := rowsToStr(t, db, ctx, `SELECT LENGTH('a\nb'), 'a%' LIKE 'a\%'`); got != "3|true" {
		t.Errorf("default mode: %q", got)
	}
	mustExec(t, db, ctx, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'")
	if !sess.NoBackslashEscapes() {
		t.Fatal("NoBackslashEscapes is off")
	}
	if got := rowsToStr(t, db, ctx, `SELECT 'a\nb', LENGTH('a\nb'), 'c:\temp', 'a%' LIKE 'a\%', 'a\b' LIKE 'a\b'`); got != `a\nb|4|c:\temp|false|true` {
		t.Errorf("NO_BACKSLASH_ESCAPES: %q", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE nb (s VARCHAR(20))")
	mustExec(t, db, ctx, `INSERT INTO nb VALUES ('x\y'), ('it''s')`)
	if got := rowsToStr(t, db, ctx, "SELECT s FROM nb ORDER BY s"); got != `it's;x\y` {
		t.Errorf("stored: %q", got)
	}
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	if sess.NoBackslashEscapes() {
		t.Error("DEFAULT kept NO_BACKSLASH_ESCAPES")
	}
	if got := rowsToStr(t, db, ctx, `SELECT LENGTH('a\nb')`); got != "3" {
		t.Errorf("after DEFAULT: %q", got)
	}
}

// The MySQL protocol reports the mode in its status flags
// (SERVER_STATUS_NO_BACKSLASH_ESCAPES), so a client that interpolates
// parameters escapes quotes by doubling them; otherwise its backslash
// escapes would be read as literal backslashes.
func TestNoBackslashEscapesStatusFlag(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s&interpolateParams=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'"); err != nil {
		t.Fatal(err)
	}
	want := `it's a\b "q"`
	var got string
	if err := db.QueryRowContext(ctx, "SELECT ?", want).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("round trip = %q, want %q", got, want)
	}
}
