package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A name inside an ORDER BY expression is resolved in the FROM sources
// before the select list (#63), so when two sources have it, a select
// alias of that name does not settle it: MySQL 8.4.13 and 8.0.46
// (identical results) refuse SELECT a.w AS v ... FROM dw a JOIN dm b ...
// ORDER BY -v with 1052 "Column 'v' in order clause is ambiguous" when the
// statement is prepared, so also at COM_STMT_PREPARE and for empty inputs
// (audit #496 of #63). Before #63 the alias was substituted and the rows
// sorted by it; 0334b0dc read a.v silently. A USING/NATURAL merge of the
// name counts once; a third source with the name outside the merge is
// 1052 again. An unknown column MySQL binds earlier is its 1054.

var orderAliasAmbiguitySetup = []string{
	`CREATE TABLE dw (id INT, v INT, w INT)`,
	`INSERT INTO dw VALUES (1,10,3),(2,20,1),(3,5,2)`,
	`CREATE TABLE dm (id INT, v INT)`,
	`INSERT INTO dm VALUES (1,7),(2,8),(3,9)`,
	`CREATE TABLE dz (id INT, x INT)`,
	`INSERT INTO dz VALUES (1,1),(2,2),(3,3)`,
	`CREATE TABLE de (id INT, v INT)`,
	`CREATE TABLE dq (id INT, v INT, k INT)`,
	`INSERT INTO dq VALUES (1,10,1),(2,20,2),(3,5,3)`,
}

// orderAliasAmbiguityErrors fail with MySQL's error, with or without rows.
var orderAliasAmbiguityErrors = []struct{ sql, code, msg string }{
	{`SELECT a.w AS v, a.id FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v, a.id FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v, a.id`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b USING (id) ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a, dm b WHERE a.id = b.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN (SELECT id, v FROM dm) b ON a.id = b.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY ABS(v)`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY v + 0`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v, ROW_NUMBER() OVER (ORDER BY a.w) AS r FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	// No rows: an empty table, WHERE 1 = 0, LIMIT 0.
	{`SELECT a.w AS v FROM dw a JOIN de b ON a.id = b.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a, de b ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id WHERE 1 = 0 ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v LIMIT 0`, "1052", "Column 'v' in order clause is ambiguous"},
	// A merge of v and a third source with v outside it (#42).
	{`SELECT a.w AS v FROM dw a JOIN dq b USING (id, v) JOIN dm c ON c.id = a.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dq b USING (v) JOIN dm c ON c.id = a.id ORDER BY -v`, "1052", "Column 'v' in order clause is ambiguous"},
	// Bind order: the select list, then WHERE, then ORDER BY left to right.
	{`SELECT nosuch, a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v`, "1054", "Unknown column 'nosuch' in 'field list'"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id WHERE id = 1 ORDER BY -v`, "1052", "Column 'id' in where clause is ambiguous"},
	{`SELECT id, a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v`, "1052", "Column 'id' in field list is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id WHERE v > 0 ORDER BY -v`, "1052", "Column 'v' in where clause is ambiguous"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id WHERE nosuch = 1 AND id = 1 ORDER BY -v`, "1054", "Unknown column 'nosuch' in 'where clause'"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY nosuch, -v`, "1054", "Unknown column 'nosuch' in 'order clause'"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v, nosuch`, "1052", "Column 'v' in order clause is ambiguous"},
}

// orderAliasAmbiguityAccepted are controls MySQL accepts.
var orderAliasAmbiguityAccepted = []struct{ sql, want string }{
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -a.v`, "1;3;2"},
	{`SELECT a.w AS v FROM dw a JOIN dz b ON a.id = b.id ORDER BY -v`, "1;3;2"},
	{`SELECT a.w AS z FROM dw a JOIN dm b ON a.id = b.id ORDER BY -z`, "3;2;1"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY v`, "1;2;3"},
	{`SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY 1 DESC`, "3;2;1"},
	{`SELECT a.w AS v FROM dw a JOIN dq b USING (id, v) ORDER BY -v`, "1;3;2"},
	{`SELECT a.w AS v FROM dw a NATURAL JOIN dq b ORDER BY -v`, "1;3;2"},
	{`SELECT w AS v FROM dw ORDER BY -v`, "1;3;2"},
}

func TestOrderByExprAliasAmbiguity(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range orderAliasAmbiguitySetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range orderAliasAmbiguityAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range orderAliasAmbiguityErrors {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s = %q, want error %s %s", tc.sql, got, tc.code, tc.msg)
		}
	}
}

// Over the MySQL protocol the errors come with MySQL's code, SQLSTATE and
// message from COM_QUERY and from COM_STMT_PREPARE (go-sql-driver's
// Prepare sends only that command), and the controls prepare and run.
func TestOrderByExprAliasAmbiguityOverProtocol(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, q := range orderAliasAmbiguitySetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, error) {
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var v sql.NullString
			if err := rows.Scan(&v); err != nil {
				return "", err
			}
			out = append(out, v.String)
		}
		return strings.Join(out, ";"), rows.Err()
	}
	for _, tc := range orderAliasAmbiguityAccepted {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err := stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("execute %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		_ = stmt.Close()
		rows, err = db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
	}
	states := map[string]string{"1052": "23000", "1054": "42S22"}
	check := func(err error, code, msg string) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error %s", err, code)
		}
		if fmt.Sprint(me.Number) != code || string(me.SQLState[:]) != states[code] || me.Message != msg {
			return fmt.Sprintf("got %d %s %q, want %s %s %q", me.Number, me.SQLState[:], me.Message, code, states[code], msg)
		}
		return ""
	}
	for _, tc := range orderAliasAmbiguityErrors {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want %s from COM_STMT_PREPARE", tc.sql, tc.code)
		} else if m := check(err, tc.code, tc.msg); m != "" {
			t.Errorf("prepare %s: %s", tc.sql, m)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_, err = collect(rows)
		}
		if m := check(err, tc.code, tc.msg); m != "" {
			t.Errorf("query %s: %s", tc.sql, m)
		}
	}
}
