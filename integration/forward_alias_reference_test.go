package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// A subquery in a SELECT item that reads a SELECT alias of the same or a
// later item of an enclosing query (no nearer scope and no source column of
// that query has the name) is MySQL's 1247 (42S22) "Reference 'w' not
// supported (forward reference in item list)", raised when the statement
// is bound: with no rows, LIMIT 0 and at COM_STMT_PREPARE too. CobaltDB
// gave 1054 when a row was evaluated and accepted the statement otherwise.
// The wanted results are MySQL 8.4.13's and 8.0.46's (identical on both).

var forwardAliasSetup = []string{
	`CREATE TABLE fa (id INT PRIMARY KEY, label VARCHAR(10))`,
	`CREATE TABLE fa2 (id INT PRIMARY KEY, w INT)`,
	`CREATE TABLE fa0 (id INT PRIMARY KEY)`,
	`INSERT INTO fa VALUES (1,'a'),(2,'b')`,
	`INSERT INTO fa2 VALUES (7,70)`,
}

// forwardAliasErrors are 1247; name is the reference as written.
var forwardAliasErrors = []struct{ sql, name string }{
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa`, "w"},
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa WHERE 1=0`, "w"},
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa LIMIT 0`, "w"},
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa0`, "w"},
	{`SELECT (SELECT w) AS v, 1 AS w`, "w"},
	{`SELECT (SELECT (SELECT w)) AS v, 1 AS w FROM fa`, "w"},
	{`SELECT (SELECT W) AS v, 1 AS w FROM fa`, "W"},
	{`SELECT (SELECT w) + 0 AS v, 1 AS w FROM fa`, "w"},
	{`SELECT (SELECT w) AS w FROM fa`, "w"},
	{`SELECT (SELECT v) AS v FROM fa`, "v"},
	{`SELECT (SELECT (SELECT id) AS id) + 0 AS result_id FROM fa ORDER BY id`, "id"},
	{`SELECT (SELECT w2 FROM fa2) AS v, 1 AS w2 FROM fa`, "w2"},
	{`SELECT (SELECT 1 FROM fa2 WHERE id = w2) AS v, 1 AS w2 FROM fa`, "w2"},
	{`SELECT 1 IN (SELECT w) AS v, 1 AS w FROM fa`, "w"},
	{`SELECT EXISTS (SELECT 1 WHERE w = 1) AS v, 1 AS w FROM fa`, "w"},
	{`SELECT (SELECT c) AS v, COUNT(*) AS c FROM fa`, "c"},
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa GROUP BY id`, "w"},
	{`SELECT (SELECT w) AS v, id w FROM fa`, "w"},
	{`SELECT (SELECT w) AS v, 1 AS w FROM fa p, fa q WHERE 1=0`, "w"},
	{`SELECT (SELECT z) AS u, 1 AS w, 2 AS z FROM fa`, "z"},
	{`SELECT * FROM (SELECT (SELECT w) AS v, 1 AS w FROM fa) d`, "w"},
	{`SELECT 1, 2 UNION SELECT (SELECT w) AS v, 1 AS w FROM fa`, "w"},
	{`SELECT CASE WHEN (SELECT w) THEN 1 END AS v, 1 AS w FROM fa`, "w"},
	{`SELECT (SELECT SUM(w)) AS v, 1 AS w FROM fa`, "w"},
}

// forwardAliasAccepted bind to a nearer or source column; want is the rows.
var forwardAliasAccepted = []struct{ sql, want string }{
	{`SELECT (SELECT id) AS id FROM fa ORDER BY 1`, "1;2"},
	{`SELECT (SELECT label) AS v, 'x' AS label FROM fa ORDER BY id`, "a|x;b|x"},
	{`SELECT (SELECT w FROM fa2) AS v, 1 AS w FROM fa`, "70|1;70|1"},
	{`SELECT (SELECT id) AS v, 1 AS id FROM fa ORDER BY v`, "1|1;2|1"},
	{`SELECT fa.id, (SELECT w) FROM fa, (SELECT 1 AS w) d ORDER BY fa.id`, "1|1;2|1"},
	{`SELECT (SELECT w FROM fa2) AS v, 1 AS w FROM fa WHERE 1=0`, ""},
}

// forwardAliasOther keep their own errors: a name no scope has (1054) and
// a name two sources share (1052) are not forward references.
var forwardAliasOther = []struct{ sql, want string }{
	{`SELECT (SELECT nosuch) AS v, 1 AS w FROM fa`, "column not found: nosuch"},
	{`SELECT (SELECT id) AS v, 1 AS id FROM fa p, fa q`, "ambiguous column name: id"},
	{`SELECT w, 1 AS w FROM fa`, "Unknown column 'w' in 'field list'"},
}

// forwardAliasMixed hold both a 1052 and a 1247 reference: MySQL reports
// the first in its binding order (SELECT items in order, each item's
// subqueries left to right and depth first, then WHERE and ORDER BY), with
// or without rows (MySQL 8.4.13 and 8.0.46). code is 1052 or 1247; name and
// clause are the reported reference's.
type mixedBindCase struct {
	sql          string
	code         int
	name, clause string
}

var forwardAliasMixed = []mixedBindCase{
	{`SELECT (SELECT id) AS v, (SELECT w) AS v2, 1 AS w FROM fa p, fa q`, 1052, "id", "field list"},
	{`SELECT (SELECT w) AS v2, (SELECT id) AS v, 1 AS w FROM fa p, fa q`, 1247, "w", ""},
	{`SELECT (SELECT id) AS v, (SELECT w) AS v2, 1 AS w FROM fa0 p, fa0 q`, 1052, "id", "field list"},
	{`SELECT (SELECT w) AS v2, (SELECT id) AS v, 1 AS w FROM fa0 p, fa0 q`, 1247, "w", ""},
	{`SELECT (SELECT id) AS v, (SELECT w) AS v2, 1 AS w FROM fa p, fa q WHERE 1=0`, 1052, "id", "field list"},
	{`SELECT (SELECT w) AS v2, (SELECT id) AS v, 1 AS w FROM fa p, fa q LIMIT 0`, 1247, "w", ""},
	{`SELECT (SELECT w) AS v2, 1 AS w FROM fa p, fa q WHERE (SELECT id) = 1`, 1247, "w", ""},
	{`SELECT (SELECT w) AS v2, 1 AS w FROM fa p, fa q ORDER BY (SELECT id)`, 1247, "w", ""},
	{`SELECT (SELECT (SELECT id) + (SELECT w)) AS v2, 1 AS w FROM fa p, fa q`, 1052, "id", "field list"},
	{`SELECT (SELECT (SELECT w) + (SELECT id)) AS v2, 1 AS w FROM fa p, fa q`, 1247, "w", ""},
	{`SELECT (SELECT w + id) AS v2, 1 AS w FROM fa p, fa q`, 1247, "w", ""},
	{`SELECT (SELECT id + w) AS v2, 1 AS w FROM fa p, fa q`, 1052, "id", "field list"},
	{`SELECT 1 FROM fa p, fa q WHERE EXISTS (SELECT 1 WHERE id = 1) AND (SELECT (SELECT w) AS z, 1 AS w) = 1`, 1052, "id", "where clause"},
}

// engineText and wireText are the engine's and MySQL's texts of a mixed
// case's error.
func (tc mixedBindCase) texts() (engineText, wireText string, state string) {
	if tc.code == 1247 {
		return forwardAliasMessage(tc.name), forwardAliasMessage(tc.name), "42S22"
	}
	return fmt.Sprintf("ambiguous column name: %s in %s", tc.name, tc.clause),
		fmt.Sprintf("Column '%s' in %s is ambiguous", tc.name, tc.clause), "23000"
}

func forwardAliasMessage(name string) string {
	return fmt.Sprintf("Reference '%s' not supported (forward reference in item list)", name)
}

func TestForwardAliasReferenceInSubquery(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range forwardAliasSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range forwardAliasErrors {
		// The engine keeps its derived-table wrapper; the protocol sends
		// MySQL's text alone (TestForwardAliasReferenceOverProtocol).
		if got := strings.Replace(rowsToStr(t, db, ctx, tc.sql), "error in derived table 'd': ", "", 1); got != "ERR:"+forwardAliasMessage(tc.name) {
			t.Errorf("%s = %q, want the 1247 text", tc.sql, got)
		}
	}
	for _, tc := range forwardAliasMixed {
		want, _, _ := tc.texts()
		if got := rowsToStr(t, db, ctx, tc.sql); got != "ERR:"+want {
			t.Errorf("%s = %q, want %q", tc.sql, got, "ERR:"+want)
		}
	}
	for _, tc := range forwardAliasAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range forwardAliasOther {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.want) {
			t.Errorf("%s = %q, want an error containing %q", tc.sql, got, tc.want)
		}
	}
}

// Over the MySQL protocol the error is 1247 / 42S22 with MySQL's text from
// COM_STMT_PREPARE alone (go-sql-driver's Prepare sends only that command;
// the rejected statements are never executed through it) and from a text
// query; accepted statements prepare and execute with the text query's rows.
func TestForwardAliasReferenceOverProtocol(t *testing.T) {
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
	for _, q := range forwardAliasSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	is1247 := func(err error, name string) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1247", err)
		}
		if me.Number != 1247 || string(me.SQLState[:]) != "42S22" || me.Message != forwardAliasMessage(name) {
			return fmt.Sprintf("got %d %s %q, want 1247 42S22 %q", me.Number, me.SQLState[:], me.Message, forwardAliasMessage(name))
		}
		return ""
	}
	for _, tc := range forwardAliasErrors {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1247 from COM_STMT_PREPARE", tc.sql)
		} else if msg := is1247(err, tc.name); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if msg := is1247(err, tc.name); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
	isCode := func(err error, tc mixedBindCase) string {
		_, text, state := tc.texts()
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error %d", err, tc.code)
		}
		if int(me.Number) != tc.code || string(me.SQLState[:]) != state || me.Message != text {
			return fmt.Sprintf("got %d %s %q, want %d %s %q", me.Number, me.SQLState[:], me.Message, tc.code, state, text)
		}
		return ""
	}
	for _, tc := range forwardAliasMixed {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want %d from COM_STMT_PREPARE", tc.sql, tc.code)
		} else if msg := isCode(err, tc); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if msg := isCode(err, tc); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
	collect := func(rows *sql.Rows) string {
		defer func() { _ = rows.Close() }()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "SCANERR:" + err.Error()
			}
			cells := make([]string, len(cols))
			for i, v := range vals {
				cells[i] = v.String
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";")
	}
	for _, tc := range forwardAliasAccepted {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err := stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got := collect(rows); got != tc.want {
			t.Errorf("execute %s = %q, want %q", tc.sql, got, tc.want)
		}
		_ = stmt.Close()
	}
}
