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

// Only an unsigned integer literal written in GROUP BY or ORDER BY is a
// column position (https://dev.mysql.com/doc/refman/8.4/en/select.html:
// "Column positions are integers and begin with 1"). A decimal or
// exponent literal (1.0, 1., 1e0, .1e1) and a negative number (-1) are
// constants, even with an integral value: every row gets the same key, so
// the next key decides the order and GROUP BY makes one group. CobaltDB
// read any number with an integral value as a position. The wanted
// results are MySQL 8.4.13's and 8.0.46's (identical on both).

var numericOrdinalSetup = []string{
	`CREATE TABLE qd (k INT, g INT)`,
	`INSERT INTO qd VALUES (3,2),(9,1),(5,1)`,
	`CREATE TABLE qa (id INT, x INT)`,
	`INSERT INTO qa VALUES (1,10),(2,20),(3,30)`,
}

var numericOrdinalCases = []struct{ sql, want string }{
	// A constant first key: rows by k (by output column 1, g, they were
	// 1|5;1|9;2|3).
	{`SELECT g, k FROM qd ORDER BY 1.0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 1.0 DESC, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 1.5, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 1e0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 1E0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 10e-1, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY .1e1, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 1., k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 2.0, g, k`, "1|5;1|9;2|3"},
	// Past the select list, zero or negative: no 1054.
	{`SELECT g, k FROM qd ORDER BY 3.0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 0.0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY -1.0, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY -1, k`, "2|3;1|5;1|9"},
	// Only the constant: insertion order.
	{`SELECT k FROM qd ORDER BY 1.0`, "3;9;5"},
	{`SELECT g, k FROM qd ORDER BY 1.0, k LIMIT 2`, "2|3;1|5"},
	{`SELECT DISTINCT g, k FROM qd ORDER BY 1.0, k`, "2|3;1|5;1|9"},
	// GROUP BY a constant: one group, whatever the value.
	{`SELECT COUNT(*) FROM qd GROUP BY 1.0`, "3"},
	{`SELECT COUNT(*) FROM qd GROUP BY 1e0`, "3"},
	{`SELECT COUNT(*) FROM qd GROUP BY 2.0`, "3"},
	{`SELECT COUNT(*) FROM qd GROUP BY 0.5`, "3"},
	{`SELECT g, SUM(k) FROM qd GROUP BY g, 1.0 ORDER BY g`, "1|14;2|3"},
	// Grouped, joined, derived and nested queries and set operations.
	{`SELECT g, SUM(k) FROM qd GROUP BY g ORDER BY 1.0, 2`, "2|3;1|14"},
	{`SELECT g, SUM(k) FROM qd GROUP BY g ORDER BY 1e0, SUM(k)`, "2|3;1|14"},
	{`SELECT a.g, b.k FROM qd a JOIN qd b ON a.k = b.k ORDER BY 1.0, b.k`, "2|3;1|5;1|9"},
	{`SELECT a.g, COUNT(*) FROM qd a JOIN qd b ON a.g = b.g GROUP BY a.g ORDER BY 1.0, 2`, "2|1;1|4"},
	{`SELECT * FROM (SELECT g, k FROM qd) d ORDER BY 1.0, k`, "2|3;1|5;1|9"},
	{`SELECT g, COUNT(*) FROM (SELECT g, k FROM qd) d GROUP BY g ORDER BY 1.0, 2`, "2|1;1|2"},
	{`SELECT COUNT(*) FROM (SELECT g, k FROM qd) d GROUP BY 1.0`, "3"},
	{`SELECT g, k FROM qd UNION ALL SELECT 0, 4 ORDER BY 1.0, k`, "2|3;0|4;1|5;1|9"},
	{`SELECT (SELECT g FROM qd ORDER BY 1.0, k LIMIT 1)`, "2"},
	{`SELECT (SELECT COUNT(*) FROM qd GROUP BY 1.0)`, "3"},
	{`SELECT g, k, ROW_NUMBER() OVER (ORDER BY 1.0, k) FROM qd ORDER BY k`, "2|3|1;1|5|2;1|9|3"},
	// Written positions keep their meaning (01, +1 and (1) are positions).
	{`SELECT g, k FROM qd ORDER BY 1, k`, "1|5;1|9;2|3"},
	{`SELECT g, k FROM qd ORDER BY 01, k`, "1|5;1|9;2|3"},
	{`SELECT g, k FROM qd ORDER BY +1, k`, "1|5;1|9;2|3"},
	{`SELECT g, k FROM qd ORDER BY (1), k`, "1|5;1|9;2|3"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 1 ORDER BY 1 DESC`, "2|1;1|2"},
	{`SELECT a.g, b.k FROM qd a JOIN qd b ON a.k = b.k ORDER BY 1, b.k`, "1|5;1|9;2|3"},
	{`SELECT g, k FROM qd UNION ALL SELECT 0, 4 ORDER BY 1, k`, "0|4;1|5;1|9;2|3"},
	// #48: an outer value in a subquery's ORDER BY / GROUP BY is a constant.
	{`SELECT qa.id, (SELECT qd.k FROM qd ORDER BY qa.id DESC LIMIT 1) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
	{`SELECT qa.id, (SELECT COUNT(*) FROM qd GROUP BY qa.id) FROM qa ORDER BY 1`, "1|3;2|3;3|3"},
}

var numericOrdinalErrors = []struct {
	sql  string
	code uint16
	text string
}{
	{`SELECT g, k FROM qd ORDER BY 3`, 1054, "Unknown column '3' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 0`, 1054, "Unknown column '0' in 'order clause'"},
	{`SELECT k FROM qd GROUP BY 2`, 1054, "Unknown column '2' in 'group statement'"},
}

// numericOrdinalSessionErrors need a session's ONLY_FULL_GROUP_BY (the
// MySQL protocol's; the embedded API without a session does not check it):
// GROUP BY a constant leaves g ungrouped.
var numericOrdinalSessionErrors = []struct {
	sql  string
	code uint16
	text string
}{
	{`SELECT g, COUNT(*) FROM qd GROUP BY 1.0`, 1055, "Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 1e0`, 1055, "Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column"},
}

func TestNumericLiteralIsNoOrdinal(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range numericOrdinalSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range numericOrdinalCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range numericOrdinalErrors {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.text) {
			t.Errorf("%s = %q, want an error with %q", tc.sql, got, tc.text)
		}
	}
}

// Over the MySQL protocol: text queries and COM_STMT_PREPARE + EXECUTE.
func TestNumericLiteralIsNoOrdinalOverProtocol(t *testing.T) {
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
	for _, q := range numericOrdinalSetup {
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
	for _, tc := range numericOrdinalCases {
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
	for _, tc := range append(numericOrdinalErrors, numericOrdinalSessionErrors...) {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_, err = collect(rows)
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != tc.code || !strings.HasPrefix(me.Message, tc.text) {
			t.Errorf("query %s: %v, want %d %q", tc.sql, err, tc.code, tc.text)
		}
	}
}
