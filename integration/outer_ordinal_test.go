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

// Only an integer literal in GROUP BY or ORDER BY is a column position
// (https://dev.mysql.com/doc/refman/8.4/en/select.html: "Column positions
// are integers and begin with 1"). An outer column a subquery's GROUP BY or
// ORDER BY reads is a constant of the outer row, whatever its value: MySQL
// groups every row into one group and leaves the order alone. CobaltDB
// substituted the outer value as a number literal and then read it as a
// position: 1054 for a value past the select list, 1242/1105 for GROUP BY,
// and a silent sort by the select list's column when the value named one.
// The wanted results are MySQL 8.4.13's and 8.0.46's (identical on both).

var outerOrdinalSetup = []string{
	`CREATE TABLE qa (id INT, x INT)`,
	`CREATE TABLE qd (k INT, g INT)`,
	`CREATE TABLE qn (v INT)`,
	`CREATE TABLE qb (b BIGINT, d DECIMAL(5,2), f DOUBLE, s VARCHAR(5))`,
	`INSERT INTO qa VALUES (1,10),(2,20),(3,30)`,
	`INSERT INTO qd VALUES (3,2),(9,1),(5,1)`,
	`INSERT INTO qn VALUES (NULL),(1)`,
	`INSERT INTO qb VALUES (1, 1.00, 1, '1'), (0, 2.00, 2e0, '2'), (-1, -1.00, 0.5, 'x')`,
}

type outerOrdinalCase struct{ sql, want string }

var outerOrdinalCases = []outerOrdinalCase{
	// The task's repro: an outer value in GROUP BY / ORDER BY.
	{`SELECT (SELECT MAX(qd.k) FROM qd GROUP BY qa.id) FROM qa ORDER BY qa.id`, "9;9;9"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY qa.id LIMIT 1) FROM qa ORDER BY qa.id`, "3;3;3"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT COUNT(*) FROM qd GROUP BY qa.id) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT MIN(qd.k) FROM qd GROUP BY qa.id ORDER BY qa.id) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id FROM qa WHERE EXISTS (SELECT 1 FROM qd GROUP BY qa.id HAVING COUNT(*) = 3) ORDER BY 1`, "1;2;3"},
	{`SELECT qa.id, (SELECT qd.k FROM qd GROUP BY qd.k, qa.id ORDER BY qa.id DESC, qd.k DESC LIMIT 1) FROM qa ORDER BY 1`, "1|9;2|9;3|9"},
	// Unqualified outer name (qd has no id).
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	// NULL, and the value 1 that named a valid position (silently sorted
	// by k before: 9).
	{`SELECT (SELECT qd.k FROM qd ORDER BY qn.v DESC LIMIT 1) FROM qn ORDER BY qn.v`, "3;3"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY qn.v) FROM qn ORDER BY qn.v`, "3;3"},
	// BIGINT 1/0/-1, DECIMAL, DOUBLE 0.5 and a string.
	{`SELECT (SELECT qd.k FROM qd ORDER BY qb.b DESC LIMIT 1) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY qb.d DESC LIMIT 1) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY qb.f DESC LIMIT 1) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY qb.s DESC LIMIT 1) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY qb.b) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY qb.d) FROM qb ORDER BY qb.b`, "3;3;3"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY qb.f) FROM qb ORDER BY qb.b`, "3;3;3"},
	// A qualifier naming a local source without the column reads the
	// outer one (#47), nested and lateral subqueries, an IN subquery, the
	// outer value inside an expression next to it, and a real position
	// after it.
	{`SELECT qa.id, (SELECT qa.k FROM qd qa ORDER BY qa.id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1)) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT (SELECT COUNT(*) FROM qd GROUP BY qa.id) FROM qn WHERE qn.v = 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, l.k FROM qa, LATERAL (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) l ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, l.c FROM qa, LATERAL (SELECT COUNT(*) c FROM qd GROUP BY qa.id) l ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id FROM qa WHERE qa.x IN (SELECT qd.k * 10 FROM qd GROUP BY qd.k, qa.id) ORDER BY 1`, "3"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id IS NULL, qa.id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT GROUP_CONCAT(qd.k ORDER BY qd.k) FROM qd GROUP BY qa.id) FROM qa ORDER BY 1`, "1|3,5,9;2|3,5,9;3|3,5,9"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id DESC, 1 DESC LIMIT 1) FROM qa ORDER BY 1`, "1|9;2|9;3|9"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa GROUP BY qa.id ORDER BY qa.id`, "3;3;3"},
	// Controls that already matched: local names shadow the outer ones,
	// expressions of the outer value, real positions.
	{`SELECT qa.id, (SELECT COUNT(*) FROM qa qa2 WHERE qa2.id = qa.id GROUP BY id) FROM qa ORDER BY 1`, "1|1;2|1;3|1"},
	{`SELECT qa.id, (SELECT MAX(qa2.x) FROM qa qa2 GROUP BY id ORDER BY id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|30;2|30;3|30"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY (SELECT qa.id) DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id + 0 DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT (SELECT MAX(k) FROM qd GROUP BY g ORDER BY 1 DESC LIMIT 1) FROM qa ORDER BY qa.id`, "9;9;9"},
	{`SELECT (SELECT g FROM qd GROUP BY 1 ORDER BY 1 DESC LIMIT 1) FROM qa ORDER BY qa.id`, "2;2;2"},
	{`SELECT (SELECT k FROM qd ORDER BY 1 DESC LIMIT 1) FROM qa ORDER BY qa.id`, "9;9;9"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 1 ORDER BY 1 DESC`, "2|1;1|2"},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa WHERE 1=0`, ""},
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa LIMIT 0`, ""},
}

// Real positions past the select list keep MySQL's 1054.
var outerOrdinalInvalid = []struct{ sql, text string }{
	{`SELECT (SELECT k FROM qd ORDER BY 2) FROM qa`, "Unknown column '2' in 'order clause'"},
	{`SELECT (SELECT k FROM qd GROUP BY 2) FROM qa`, "Unknown column '2' in 'group statement'"},
	{`SELECT k FROM qd ORDER BY 2`, "Unknown column '2' in 'order clause'"},
}

// A prepared statement run with each outer value in turn.
var outerOrdinalPrepared = []struct {
	sql  string
	args []int
	want string
}{
	{`SELECT (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa WHERE qa.id = ?`, []int{1, 2, 3, 1}, "3"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY qa.id) FROM qa WHERE qa.id = ?`, []int{1, 2, 3, 1}, "3"},
	{`SELECT (SELECT MAX(qd.k) FROM qd GROUP BY qa.id) FROM qa WHERE qa.id = ?`, []int{1, 2, 3, 1}, "9"},
	{`SELECT (SELECT qd.k FROM qd ORDER BY ? DESC LIMIT 1) FROM qa WHERE qa.id = 1`, []int{1, 5}, "3"},
}

func TestOuterReferenceIsNoOrdinal(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range outerOrdinalSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range outerOrdinalCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range outerOrdinalInvalid {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.text) {
			t.Errorf("%s = %q, want an error with %q", tc.sql, got, tc.text)
		}
	}
	for _, tc := range outerOrdinalPrepared {
		for _, a := range tc.args {
			rows, err := db.Query(ctx, tc.sql, a)
			if err != nil {
				t.Errorf("%s [%d]: %v", tc.sql, a, err)
				continue
			}
			var got []string
			for rows.Next() {
				var v interface{}
				if err := rows.Scan(&v); err != nil {
					t.Errorf("%s [%d]: scan: %v", tc.sql, a, err)
				}
				got = append(got, fmt.Sprintf("%v", v))
			}
			_ = rows.Close()
			if strings.Join(got, ";") != tc.want {
				t.Errorf("%s [%d] = %q, want %q", tc.sql, a, strings.Join(got, ";"), tc.want)
			}
		}
	}
}

// Over the MySQL protocol: text queries, COM_STMT_PREPARE + EXECUTE of
// each case, and a prepared statement executed with each outer value.
func TestOuterReferenceIsNoOrdinalOverProtocol(t *testing.T) {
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
	for _, q := range outerOrdinalSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, error) {
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			return "", err
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", err
			}
			cells := make([]string, len(cols))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";"), rows.Err()
	}
	for _, tc := range outerOrdinalCases {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("execute %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		_ = stmt.Close()
	}
	for _, tc := range outerOrdinalInvalid {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_, err = collect(rows)
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1054 || me.Message != tc.text {
			t.Errorf("query %s: %v, want 1054 %q", tc.sql, err, tc.text)
		}
	}
	for _, tc := range outerOrdinalPrepared {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		for _, a := range tc.args {
			rows, err := stmt.QueryContext(ctx, a)
			if err != nil {
				t.Errorf("execute %s [%d]: %v", tc.sql, a, err)
			} else if got, err := collect(rows); err != nil || got != tc.want {
				t.Errorf("execute %s [%d] = %q (%v), want %q", tc.sql, a, got, err, tc.want)
			}
		}
		_ = stmt.Close()
	}
}
