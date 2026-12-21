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

// A client with SET NAMES sjis (multi-byte, whose trail bytes include the
// backslash) and the other connection character sets: statement text,
// prepared parameters, results, metadata and errors are converted with
// MySQL's tables. The expected bytes are MySQL 8.4's for the same
// statements. Before, only latin1 was converted: '表' (95 5C) reached
// the lexer as a lead byte and an escaping backslash.
func TestMySQLSJISConnection(t *testing.T) {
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
	sjis := open("charset=sjis&interpolateParams=false")
	defer sjis.Close()
	utf := open("collation=utf8mb4_general_ci")
	defer utf.Close()
	exec := func(c *sql.DB, q string, args ...any) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("%q: %v", q, err)
		}
	}
	read := func(c *sql.DB, q string, args ...any) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		out := ""
		for rows.Next() {
			vals := make([]sql.RawBytes, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for i, v := range vals {
				if i > 0 {
					out += "|"
				}
				out += string(v)
			}
			out += ";"
		}
		return out
	}

	exec(utf, "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(20))")
	exec(sjis, "INSERT INTO t VALUES (1, '\x95\x5c')")                      // 表
	exec(sjis, "INSERT INTO t VALUES (2, '\xb1x\x83\x65\x83\x58\x83\x67')") // ｱxテスト
	exec(sjis, `INSERT INTO t VALUES (3, 'a\\b')`)
	exec(sjis, "INSERT INTO t VALUES (?, ?)", 4, "\x95\x5c\x83\x65") // 表テ
	exec(utf, "INSERT INTO t VALUES (5, 'x€')")

	if got, want := read(utf, "SELECT s, HEX(s) FROM t ORDER BY id"),
		`表|E8A1A8;ｱxテスト|EFBDB178E38386E382B9E38388;a\b|615C62;表テ|E8A1A8E38386;x€|78E282AC;`; got != want {
		t.Errorf("utf8mb4 client reads %q, want %q", got, want)
	}
	// MySQL writes '\' as 0x815F and '€', which sjis lacks, as '?'.
	if got, want := read(sjis, "SELECT s FROM t ORDER BY id"),
		"\x95\x5c;\xb1x\x83\x65\x83\x58\x83\x67;a\x81\x5fb;\x95\x5c\x83\x65;x?;"; got != want {
		t.Errorf("sjis client reads %q, want %q", got, want)
	}
	if got, want := read(sjis, "SELECT id FROM t WHERE s = ? OR s LIKE '%\x83\x58%' ORDER BY id", "\x95\x5c"), "1;2;"; got != want {
		t.Errorf("sjis comparisons: %q, want %q", got, want)
	}
	if got, want := read(sjis, "SELECT CHAR_LENGTH(s), _utf8mb4 0xC3A7 FROM t WHERE id = 2"), "5|?;"; got != want {
		t.Errorf("sjis lengths: %q, want %q", got, want)
	}
	if got, want := read(sjis, "SELECT @@character_set_client, @@collation_connection"), "sjis|sjis_japanese_ci;"; got != want {
		t.Errorf("sjis session: %q, want %q", got, want)
	}
	// Errors name the statement's text in the client's character set.
	if _, err := sjis.ExecContext(ctx, "SELECT * FROM nosuch_\x95\x5c"); err == nil || !strings.Contains(err.Error(), "nosuch_\x95\x5c") {
		t.Errorf("error = %v", err)
	}
	if _, err := sjis.ExecContext(ctx, "SET NAMES ucs2"); err == nil || !strings.Contains(err.Error(), "1231") {
		t.Errorf("SET NAMES ucs2: %v", err)
	}

	// Other sets on the same connection: SET NAMES switches both sides,
	// character_set_results alone switches results.
	exec(sjis, "SET NAMES gb18030")
	if got, want := read(sjis, "SELECT CONCAT(s, _utf8mb4 0xF09F9880) FROM t WHERE id = 1"), "\xb1\xed\x94\x39\xfc\x36;"; got != want {
		t.Errorf("gb18030 client reads %q, want %q", got, want)
	}
	exec(sjis, "SET NAMES ujis")
	exec(sjis, "INSERT INTO t VALUES (6, '\x8f\xa2\xb7\xa4\xa2')") // ~あ, the tilde as a JIS X 0212 code
	if got, want := read(utf, "SELECT HEX(s) FROM t WHERE id = 6"), "7EE38182;"; got != want {
		t.Errorf("ujis insert stored %q, want %q", got, want)
	}
	exec(sjis, "SET character_set_results = utf16le")
	if got, want := read(sjis, "SELECT s FROM t WHERE id = 1"), "\x68\x88;"; got != want {
		t.Errorf("utf16le results %q, want %q", got, want)
	}
	exec(sjis, "SET NAMES ascii")
	if got, want := read(sjis, "SELECT s FROM t WHERE id IN (1, 3) ORDER BY id"), `?;a\b;`; got != want {
		t.Errorf("ascii results %q, want %q", got, want)
	}
}
