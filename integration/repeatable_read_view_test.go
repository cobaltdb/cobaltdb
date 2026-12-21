package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// REPEATABLE READ sessions read one view per transaction, taken as
// InnoDB takes it: at the first consistent read, not at START
// TRANSACTION (WITH CONSISTENT SNAPSHOT: at once, ignored with warning
// 138 under another isolation level); with autocommit off a SELECT of a
// table begins the transaction; locking reads, the reads of INSERT ...
// SELECT, UPDATE/DELETE subqueries and CREATE TABLE ... SELECT see current
// rows; a table created, truncated or altered after the view is 1412; a
// ROLLBACK TO a savepoint set before the transaction did anything ends
// the view. The transcript holds MySQL 8.4.13's answers.
func TestRepeatableReadViewMatchesMySQL(t *testing.T) {
	runMySQLTranscript(t, "testdata/repeatable_read_view.txt")
}

// runMySQLTranscript runs a transcript of MySQL's answers (testdata) on a
// fresh server: each '== ' line opens fresh connections A, B and C; each
// other line is 'conn: statement => result'.
func runMySQLTranscript(t *testing.T, file string) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	edb, err := engine.Open(t.TempDir()+"/rr.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.13-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/app?timeout=3s&readTimeout=20s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0) // a closed connection ends its session
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	conns := map[string]*sql.Conn{}
	closeAll := func() {
		for _, c := range conns {
			_ = c.Close()
		}
		conns = map[string]*sql.Conn{}
	}
	defer closeAll()
	scenario := ""
	for n, line := range strings.Split(string(data), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "==") {
			closeAll()
			scenario = line
			for _, name := range []string{"A", "B", "C"} {
				c, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				conns[name] = c
			}
			continue
		}
		who, rest, _ := strings.Cut(line, ": ")
		stmt, want, ok := strings.Cut(rest, " => ")
		if !ok {
			t.Fatalf("line %d: no result: %q", n+1, line)
		}
		if got := runTranscriptStatement(ctx, conns[who], stmt); got != want {
			t.Errorf("%s\n  %s: %s\n  got  %s\n  want %s", scenario, who, stmt, got, want)
		}
	}
}

// runTranscriptStatement runs stmt on c and words its result as the
// transcript does: "[row | row]" with columns joined by commas, "ok", or
// "ERR <MySQL error number>".
func runTranscriptStatement(ctx context.Context, c *sql.Conn, stmt string) string {
	errText := func(err error) string {
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			return fmt.Sprintf("ERR %d", me.Number)
		}
		return "ERR " + err.Error()
	}
	rows, err := c.QueryContext(ctx, stmt)
	if err != nil {
		return errText(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptr := make([]any, len(cols))
		for i := range vals {
			ptr[i] = &vals[i]
		}
		if err := rows.Scan(ptr...); err != nil {
			return errText(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = "NULL"
			if v.Valid {
				parts[i] = v.String
			}
		}
		out = append(out, strings.Join(parts, ","))
	}
	if err := rows.Err(); err != nil {
		return errText(err)
	}
	if len(cols) == 0 {
		return "ok"
	}
	return "[" + strings.Join(out, " | ") + "]"
}
