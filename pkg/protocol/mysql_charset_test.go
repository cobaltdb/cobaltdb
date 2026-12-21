package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/charset"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

func TestLatin1Conversion(t *testing.T) {
	latin1 := charset.Lookup("latin1")
	for _, s := range []string{"", "plain", "çağrı €ÿ", "\u0081x\u009d"} {
		l := latin1.Encode(s)
		if back := latin1.Decode(l); back != s && s != "çağrı €ÿ" {
			t.Errorf("%q -> %q -> %q", s, l, back)
		}
	}
	// ğ and ı are not latin1: MySQL writes '?'.
	if got := latin1.Encode("çağrı €ÿ"); got != "\xe7a?r? \x80\xff" {
		t.Errorf("latin1 Encode = %q", got)
	}
	if got := latin1.Decode("\xe7\x80\xff"); got != "ç€ÿ" {
		t.Errorf("latin1 Decode = %q", got)
	}
}

// A client connected with latin1 (handshake collation or SET NAMES latin1)
// sends latin1 bytes and reads latin1 back, as from MySQL; the text is
// stored as UTF-8, so a utf8mb4 client reads the same characters. The
// latin1 bytes used to be stored as they came (invalid UTF-8) and UTF-8
// text went back to the latin1 client undecoded.
func TestMySQLLatin1Connection(t *testing.T) {
	db, err := engine.Open(":memory:", engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := NewMySQLServer(db, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func(params string) *sql.DB {
		c, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s&%s", srv.Addr(), params))
		if err != nil {
			t.Fatal(err)
		}
		c.SetMaxOpenConns(1)
		return c
	}
	latin := open("collation=latin1_swedish_ci&interpolateParams=false")
	defer latin.Close()
	utf := open("collation=utf8mb4_general_ci")
	defer utf.Close()

	if _, err := latin.ExecContext(ctx, "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(20))"); err != nil {
		t.Fatal(err)
	}
	// 'çé€' in latin1 (cp1252) bytes, as text and as a prepared parameter.
	if _, err := latin.ExecContext(ctx, "INSERT INTO t VALUES (1, '\xe7\xe9\x80')"); err != nil {
		t.Fatal(err)
	}
	if _, err := latin.ExecContext(ctx, "INSERT INTO t VALUES (?, ?)", 2, "\xe7\xe9\x80"); err != nil {
		t.Fatal(err)
	}
	if _, err := utf.ExecContext(ctx, "INSERT INTO t VALUES (3, 'ö')"); err != nil {
		t.Fatal(err)
	}
	read := func(c *sql.DB, q string) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := ""
		for rows.Next() {
			var a, b string
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatal(err)
			}
			out += a + "|" + b + ";"
		}
		return out
	}
	if got, want := read(utf, "SELECT s, HEX(s) FROM t ORDER BY id"), "çé€|C3A7C3A9E282AC;çé€|C3A7C3A9E282AC;ö|C3B6;"; got != want {
		t.Errorf("utf8mb4 client reads %q, want %q", got, want)
	}
	if got, want := read(latin, "SELECT s, HEX(s) FROM t ORDER BY id"), "\xe7\xe9\x80|C3A7C3A9E282AC;\xe7\xe9\x80|C3A7C3A9E282AC;\xf6|C3B6;"; got != want {
		t.Errorf("latin1 client reads %q, want %q", got, want)
	}
	// SET NAMES switches a connection either way.
	if _, err := utf.ExecContext(ctx, "SET NAMES latin1"); err != nil {
		t.Fatal(err)
	}
	if got, want := read(utf, "SELECT s, id FROM t WHERE id = 3"), "\xf6|3;"; got != want {
		t.Errorf("after SET NAMES latin1: %q, want %q", got, want)
	}
	if _, err := utf.ExecContext(ctx, "SET NAMES utf8mb4"); err != nil {
		t.Fatal(err)
	}
	if got, want := read(utf, "SELECT s, id FROM t WHERE id = 3"), "ö|3;"; got != want {
		t.Errorf("after SET NAMES utf8mb4: %q, want %q", got, want)
	}
}
