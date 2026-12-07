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

// A standalone ORDER BY position or qualified name under select aliases
// that swap names (#65). MySQL orders by the select item at a position
// and by the source column a qualified name binds
// (https://dev.mysql.com/doc/refman/8.4/en/select.html: "Column positions
// are integers and begin with 1"; a qualified name is a column
// reference, never an alias), whatever the aliases are called:
//
//	SELECT v AS w, w AS v FROM dwa ORDER BY 1        -- by v (item 1)
//	SELECT v AS w, w AS v FROM dwa ORDER BY id, dwa.w -- by the source w
//
// CobaltDB rewrote ORDER BY 1 to the item's expression, the name v, which
// then found the alias `w AS v`; a qualified name found the alias of its
// column name. A bare name is still the select alias, and #63 keeps
// ORDER BY expressions reading the sources. The wanted results are MySQL
// 8.4.13's and 8.0.46's (identical on both).

var orderStandaloneSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
}

var orderStandaloneCases = []struct{ sql, want string }{
	// Positions.
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 1`, "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 2`, "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 1 DESC`, "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT id, v AS w, w AS v FROM dwa ORDER BY 2, 3`, "3|NULL|5;2|5|2;1|10|3;3|15|4;2|20|1"},
	{`SELECT v AS w, w AS v FROM dwa d ORDER BY 1, d.w`, "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v + 0 AS w, w AS v FROM dwa ORDER BY 1`, "NULL|5;5|2;10|3;15|4;20|1"},
	// Qualified names: the source column.
	{`SELECT v AS w, w AS v FROM dwa ORDER BY id, dwa.w`, "10|3;20|1;5|2;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY id, dwa.v`, "10|3;5|2;20|1;NULL|5;15|4"},
	{`SELECT w AS v FROM dwa ORDER BY dwa.v`, "5;2;3;4;1"},
	{`SELECT w AS v FROM dwa ORDER BY dwa.v DESC`, "1;4;3;2;5"},
	{`SELECT v AS w, w AS v FROM dwa d ORDER BY d.w`, "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM dwa WHERE id > 1 ORDER BY dwa.w`, "20|1;5|2;15|4;NULL|5"},
	// LIMIT and OFFSET after the ordering.
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 1 LIMIT 2`, "NULL|5;5|2"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 1 LIMIT 2 OFFSET 1`, "5|2;10|3"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY dwa.w LIMIT 2`, "20|1;5|2"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY dwa.w DESC LIMIT 2 OFFSET 1`, "15|4;10|3"},
	// Windows.
	{`SELECT v AS w, w AS v, SUM(v) OVER () AS a FROM dwa ORDER BY 1`, "NULL|5|50;5|2|50;10|3|50;15|4|50;20|1|50"},
	{`SELECT v AS w, w AS v, SUM(v) OVER () AS a FROM dwa ORDER BY id, dwa.w`, "10|3|50;20|1|50;5|2|50;15|4|50;NULL|5|50"},
	{`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY id, w) AS r FROM dwa ORDER BY 1`, "NULL|5|5;5|2|3;10|3|1;15|4|4;20|1|2"},
	{`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY id, w) AS r FROM dwa ORDER BY dwa.w`, "20|1|2;5|2|3;10|3|1;15|4|4;NULL|5|5"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY id, w) AS r FROM dwa ORDER BY dwa.v LIMIT 3`, "5|5;2|3;3|1"},
	// Controls: bare names are the aliases, expressions read the sources
	// (#63), aliases of the column itself, a star.
	{`SELECT v AS w, w AS v FROM dwa ORDER BY w`, "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY v`, "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT w AS v FROM dwa ORDER BY v`, "1;2;3;4;5"},
	{`SELECT w AS v FROM dwa ORDER BY 1`, "1;2;3;4;5"},
	{`SELECT w AS v FROM dwa ORDER BY dwa.w`, "1;2;3;4;5"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY -v`, "NULL|5;20|1;15|4;10|3;5|2"},
	{`SELECT w AS w, v AS v FROM dwa ORDER BY 1`, "1|20;2|5;3|10;4|15;5|NULL"},
	{`SELECT *, v AS w FROM dwa ORDER BY 3, 1`, "2|20|1|20;2|5|2|5;1|10|3|10;3|15|4|15;3|NULL|5|NULL"},
}

// orderStandaloneErrors are 1054 at COM_STMT_PREPARE and COM_QUERY.
var orderStandaloneErrors = []struct{ sql, msg string }{
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 3`, "Unknown column '3' in 'order clause'"},
	{`SELECT v AS w, w AS v FROM dwa ORDER BY 0`, "Unknown column '0' in 'order clause'"},
}

func TestOrderByStandaloneBinding(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range orderStandaloneSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range orderStandaloneCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range orderStandaloneErrors {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s = %q, want an error", tc.sql, got)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows, as many columns as the select list (no hidden
// ORDER BY column) typed as MySQL types them.
func TestOrderByStandaloneBindingOverProtocol(t *testing.T) {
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
	for _, q := range orderStandaloneSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, string, error) {
		defer func() { _ = rows.Close() }()
		types, err := rows.ColumnTypes()
		if err != nil {
			return "", "", err
		}
		meta := make([]string, len(types))
		for i, ct := range types {
			meta[i] = ct.Name() + ":" + ct.DatabaseTypeName()
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(types))
			ptrs := make([]any, len(types))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", "", err
			}
			cells := make([]string, len(types))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";"), strings.Join(meta, ","), rows.Err()
	}
	wantMeta := map[string]string{
		`SELECT v AS w, w AS v FROM dwa ORDER BY 1`:                                              "w:INT,v:INT",
		`SELECT v AS w, w AS v FROM dwa ORDER BY id, dwa.w`:                                      "w:INT,v:INT",
		`SELECT w AS v FROM dwa ORDER BY dwa.v`:                                                  "v:INT",
		`SELECT v AS w, w AS v FROM dwa ORDER BY dwa.w DESC LIMIT 2 OFFSET 1`:                    "w:INT,v:INT",
		`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY id, w) AS r FROM dwa ORDER BY dwa.w`: "w:INT,v:INT,r:UNSIGNED BIGINT",
		`SELECT v AS w, w AS v, SUM(v) OVER () AS a FROM dwa ORDER BY 1`:                         "w:INT,v:INT,a:DECIMAL",
		`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY id, w) AS r FROM dwa ORDER BY dwa.v LIMIT 3`: "v:INT,r:UNSIGNED BIGINT",
	}
	for _, tc := range orderStandaloneCases {
		width := strings.Count(strings.SplitN(tc.want, ";", 2)[0], "|") + 1
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		got, textMeta, err := collect(rows)
		if err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		if n := strings.Count(textMeta, ",") + 1; n != width {
			t.Errorf("query %s: %d columns (%s), want %d", tc.sql, n, textMeta, width)
		}
		if want, ok := wantMeta[tc.sql]; ok && textMeta != want {
			t.Errorf("query %s: columns %s, want %s", tc.sql, textMeta, want)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, meta, err := collect(rows); err != nil || got != tc.want || meta != textMeta {
			t.Errorf("execute %s = %q [%s] (%v), want %q [%s]", tc.sql, got, meta, err, tc.want, textMeta)
		}
		_ = stmt.Close()
	}
	check := func(what, sql, msg string, err error) {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			t.Errorf("%s %s: error %v, want 1054", what, sql, err)
			return
		}
		if me.Number != 1054 || string(me.SQLState[:]) != "42S22" || me.Message != msg {
			t.Errorf("%s %s: got %d %s %q, want 1054 42S22 %q", what, sql, me.Number, me.SQLState[:], me.Message, msg)
		}
	}
	for _, tc := range orderStandaloneErrors {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1054", tc.sql)
		} else {
			check("prepare", tc.sql, tc.msg, err)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_, _, err = collect(rows)
		}
		check("query", tc.sql, tc.msg, err)
	}
}
