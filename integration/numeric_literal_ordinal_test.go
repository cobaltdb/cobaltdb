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
//
// MySQL reads a GROUP BY / ORDER BY item as a position only when it is an
// integer literal (sql/sql_resolver.cc find_order_in_list, 8.4: INT_ITEM,
// `uint count = (uint)order_item->val_int()`): up to 18446744073709551615,
// named as written in 1054. MySQL's position is the value's low 32 bits
// (4294967297 is column 1); CobaltDB reports 1054 past 2147483647.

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
	// #408: WITH ROLLUP over a constant key keeps the key's identity: the
	// selected constant reads NULL and GROUPING(...) 1 on its subtotal rows.
	{`SELECT 5.5, GROUPING(5.5), COUNT(*) FROM qd GROUP BY 5.5 WITH ROLLUP`, "5.5|0|3;NULL|1|3"},
	{`SELECT 1e0, GROUPING(1e0), COUNT(*) FROM qd GROUP BY 1e0 WITH ROLLUP`, "1|0|3;NULL|1|3"},
	{`SELECT -1, GROUPING(-1), COUNT(*) FROM qd GROUP BY -1 WITH ROLLUP`, "-1|0|3;NULL|1|3"},
	{`SELECT COUNT(*) FROM qd GROUP BY 1.0 WITH ROLLUP`, "3;3"},
	{`SELECT g, 5.5, GROUPING(5.5), GROUPING(g), COUNT(*) FROM qd GROUP BY g, 5.5 WITH ROLLUP`, "1|5.5|0|0|2;1|NULL|1|0|2;2|5.5|0|0|1;2|NULL|1|0|1;NULL|NULL|1|1|3"},
	{`SELECT g, 1e0, GROUPING(1e0), GROUPING(g), COUNT(*) FROM qd GROUP BY g, 1e0 WITH ROLLUP`, "1|1|0|0|2;1|NULL|1|0|2;2|1|0|0|1;2|NULL|1|0|1;NULL|NULL|1|1|3"},
	{`SELECT 5.5, g, GROUPING(5.5), GROUPING(g), COUNT(*) FROM qd GROUP BY 5.5, g WITH ROLLUP`, "5.5|1|0|0|2;5.5|2|0|0|1;5.5|NULL|0|1|3;NULL|NULL|1|1|3"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY g, 1.0 WITH ROLLUP`, "1|2;1|2;2|1;2|1;NULL|3"},
	// ORDER BY a constant the select list repeats sorts by that column
	// (NULL first); one it does not is a constant key.
	{`SELECT 5.5, GROUPING(5.5), COUNT(*) FROM qd GROUP BY 5.5 WITH ROLLUP ORDER BY 5.5`, "NULL|1|3;5.5|0|3"},
	{`SELECT 5.5 AS c, COUNT(*) FROM qd GROUP BY 5.5 WITH ROLLUP ORDER BY 1`, "NULL|3;5.5|3"},
	{`SELECT g, 5.5, COUNT(*) FROM qd GROUP BY g, 5.5 WITH ROLLUP ORDER BY 5.5, g`, "NULL|NULL|3;1|NULL|2;2|NULL|1;1|5.5|2;2|5.5|1"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY g WITH ROLLUP ORDER BY 1.0, g`, "NULL|3;1|2;2|1"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 1 WITH ROLLUP`, "1|2;2|1;NULL|3"},
	{`SELECT g, GROUPING(g), COUNT(*) FROM qd GROUP BY 1 WITH ROLLUP`, "1|0|2;2|0|1;NULL|1|3"},
	// #408: an integer literal past 18446744073709551615 is a DECIMAL, a
	// constant (sql_resolver.cc find_order_in_list: only an INT_ITEM is a
	// position), whatever its leading zeros.
	{`SELECT g, k FROM qd ORDER BY 18446744073709551616, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 18446744073709551617 DESC, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 99999999999999999999, k`, "2|3;1|5;1|9"},
	{`SELECT g, k FROM qd ORDER BY 0018446744073709551616, k`, "2|3;1|5;1|9"},
	{`SELECT COUNT(*) FROM qd GROUP BY 99999999999999999999`, "3"},
	{`SELECT 99999999999999999999, COUNT(*) FROM qd GROUP BY 99999999999999999999 WITH ROLLUP`, "99999999999999999999|3;NULL|3"},
	{`SELECT g, k FROM qd UNION ALL SELECT 0, 4 ORDER BY 18446744073709551616, k`, "2|3;0|4;1|5;1|9"},
	{`SELECT * FROM (SELECT g, k FROM qd) d ORDER BY 18446744073709551616, k`, "2|3;1|5;1|9"},
}

// numericOrdinalWireCases select a DECIMAL constant, which only the MySQL
// protocol writes at its scale (1.0; the embedded API returns 1).
var numericOrdinalWireCases = []struct{ sql, want string }{
	{`SELECT 1.0, GROUPING(1.0), COUNT(*) FROM qd GROUP BY 1.0 WITH ROLLUP`, "1.0|0|3;NULL|1|3"},
	{`SELECT g, 1.0, GROUPING(1.0), GROUPING(g), COUNT(*) FROM qd GROUP BY g, 1.0 WITH ROLLUP`, "1|1.0|0|0|2;1|NULL|1|0|2;2|1.0|0|0|1;2|NULL|1|0|1;NULL|NULL|1|1|3"},
}

var numericOrdinalErrors = []struct {
	sql  string
	code uint16
	text string
}{
	{`SELECT g, k FROM qd ORDER BY 3`, 1054, "Unknown column '3' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 0`, 1054, "Unknown column '0' in 'order clause'"},
	{`SELECT k FROM qd GROUP BY 2`, 1054, "Unknown column '2' in 'group statement'"},
	// Invalid positions are named as written.
	{`SELECT g, k FROM qd ORDER BY 00, k`, 1054, "Unknown column '00' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 03, k`, 1054, "Unknown column '03' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 4294967296, k`, 1054, "Unknown column '4294967296' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 2147483648, k`, 1054, "Unknown column '2147483648' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 9223372036854775807, k`, 1054, "Unknown column '9223372036854775807' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 9223372036854775808, k`, 1054, "Unknown column '9223372036854775808' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 18446744073709551615 DESC, k`, 1054, "Unknown column '18446744073709551615' in 'order clause'"},
	{`SELECT g, k FROM qd ORDER BY 018446744073709551615, k`, 1054, "Unknown column '018446744073709551615' in 'order clause'"},
	{`SELECT COUNT(*) FROM qd GROUP BY 18446744073709551615`, 1054, "Unknown column '18446744073709551615' in 'group statement'"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 9223372036854775808`, 1054, "Unknown column '9223372036854775808' in 'group statement'"},
	{`SELECT 18446744073709551615, COUNT(*) FROM qd GROUP BY 18446744073709551615 WITH ROLLUP`, 1054, "Unknown column '18446744073709551615' in 'group statement'"},
	{`SELECT g, k FROM qd UNION ALL SELECT 0, 4 ORDER BY 18446744073709551615, k`, 1054, "Unknown column '18446744073709551615' in 'order clause'"},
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
	{`SELECT g, COUNT(*) FROM qd GROUP BY 18446744073709551616`, 1055, "Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 99999999999999999999`, 1055, "Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column"},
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
	for _, tc := range append(numericOrdinalCases, numericOrdinalWireCases...) {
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
