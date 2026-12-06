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

// MySQL resolves a qualified column reference t.c in the nearest query
// whose source t has the column c
// (https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html: a
// correlated subquery reads a column of an outer query): a nearer source
// named t without c does not end the search, so the outer t.c is read.
// CobaltDB let any inner source named t shadow the outer one and failed
// with 1054. A nearer source that has the column still wins; a source whose
// columns are not known from its definition (JSON_TABLE, LATERAL) still
// shadows, since that is no proof of absence; a column no source t has
// stays 1054, also when another outer table has a column of that name. The
// wanted results are MySQL 8.4.13's and 8.0.46's (identical on both).

var qualifiedFallbackSetup = []string{
	`CREATE TABLE qa (id INT PRIMARY KEY, x INT)`,
	`CREATE TABLE qb (id INT PRIMARY KEY, y INT)`,
	`CREATE TABLE qd (k INT)`,
	`INSERT INTO qa VALUES (1,10),(2,20),(3,30)`,
	`INSERT INTO qb VALUES (1,100),(2,200),(4,400)`,
	`INSERT INTO qd VALUES (9)`,
}

var qualifiedFallbackAccepted = []struct{ sql, want string }{
	// The reported shape and the inner source's own clauses.
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) WHERE 1=0`, ""},
	{`SELECT (SELECT qa.id FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT qa.id + qa.k FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "6;7"},
	{`SELECT (SELECT qa.ID FROM (SELECT 5 AS k) qa) FROM qa ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT (SELECT qa.id) FROM qd qa) FROM qa ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT qa.id FROM qd qa WHERE qa.k = 9) FROM qa ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT p.x FROM (SELECT 5 AS k) p) FROM qa p ORDER BY 1`, "10;20;30"},
	{`SELECT (SELECT COUNT(*) FROM (SELECT 5 AS k) qa JOIN qd ON qa.id = 1) FROM qa ORDER BY 1`, "0;0;1"},
	{`SELECT x FROM qa WHERE EXISTS (SELECT 1 FROM (SELECT 5 AS k) qa WHERE qa.id = 2) ORDER BY x`, "20"},
	{`SELECT x FROM qa WHERE 2 IN (SELECT qa.id FROM (SELECT 5 AS k) qa) ORDER BY x`, "20"},
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa) FROM qa, qb ORDER BY 1`, "1;1;1;2;2;2;3;3;3"},
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa) AS v FROM qa GROUP BY qa.id ORDER BY 1`, "1;2;3"},
	// A single outer source is read by the name it is visible by: its
	// alias, else its table name (derived and grouped outer queries too).
	{`SELECT (SELECT (SELECT p.x) FROM (SELECT 5 AS k) p) FROM qa p ORDER BY 1`, "10;20;30"},
	{`SELECT x FROM qa p WHERE EXISTS (SELECT 1 FROM (SELECT 5 AS k) p WHERE p.x = 10)`, "10"},
	{`SELECT (SELECT p.x FROM (SELECT 5 AS k) p) FROM (SELECT * FROM qa) p ORDER BY 1`, "10;20;30"},
	{`SELECT (SELECT p.x FROM (SELECT 5 AS k) p) AS v FROM qa p GROUP BY p.id, p.x ORDER BY 1`, "10;20;30"},
	{`SELECT (SELECT qa.x FROM (SELECT 5 AS k) qa) FROM qa ORDER BY 1`, "10;20;30"},
	{`SELECT (SELECT (SELECT qa.x) FROM (SELECT 5 AS k) qa) FROM qa ORDER BY 1`, "10;20;30"},
	// Another inner source with the column does not catch the reference.
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa, (SELECT 6 AS id) q2) FROM qa ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa JOIN (SELECT 6 AS id) c ON TRUE) FROM qa ORDER BY 1`, "1;2;3"},
	// Outer joins: the raw (not merged) column, NULL on the missing side.
	{`SELECT qa.id, qb.id, (SELECT (SELECT qb.id) FROM (SELECT 5 AS k) qb) FROM qa LEFT JOIN qb USING (id) ORDER BY qa.id`, "1|1|1;2|2|2;3|NULL|NULL"},
	{`SELECT qa.id, qb.id, (SELECT (SELECT qa.id) FROM (SELECT 5 AS k) qa) FROM qa RIGHT JOIN qb USING (id) ORDER BY qb.id`, "1|1|1;2|2|2;NULL|4|NULL"},
	// Several levels: the nearest source that has the column wins.
	{`SELECT (SELECT (SELECT (SELECT qa.id) FROM (SELECT 6 AS j) qa) FROM (SELECT 5 AS k) qa) FROM qa ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT (SELECT (SELECT qa.id) FROM (SELECT 6 AS j) qa) FROM (SELECT 5 AS id) qa) FROM qa ORDER BY 1`, "5;5;5"},
	{`SELECT (SELECT (SELECT (SELECT qa.id) FROM (SELECT 6 AS id) qa) FROM (SELECT 5 AS k) qa) FROM qa ORDER BY 1`, "6;6;6"},
	{`SELECT (SELECT (SELECT qa.id) FROM (SELECT 5 AS id) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "5;5"},
	// #44's unqualified merged binding is unchanged.
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "1;2"},
}

// qualifiedFallbackErrors are 1054 for a column no source of the name has.
var qualifiedFallbackErrors = []struct{ sql, column string }{
	{`SELECT (SELECT (SELECT qa.zz) FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "zz"},
	{`SELECT (SELECT (SELECT qa.y) FROM (SELECT 5 AS k) qa) FROM qa JOIN qb USING (id) ORDER BY 1`, "y"},
	{`SELECT qa.id FROM (SELECT 5 AS k) qa`, "id"},
	// The qualifier names no outer source: not the outer alias p, nor the
	// table name p hides (#47 audit: these returned the outer x).
	{`SELECT (SELECT qz.x FROM (SELECT 5 AS k) qz) AS v FROM qa p`, "qz.x"},
	{`SELECT (SELECT qa.x FROM (SELECT 5 AS k) qa) AS v FROM qa p`, "qa.x"},
	{`SELECT (SELECT (SELECT qz.x) FROM (SELECT 5 AS k) qz) AS v FROM qa p`, "x"},
	{`SELECT x FROM qa p WHERE EXISTS (SELECT 1 FROM (SELECT 5 AS k) qz WHERE qz.x = 10)`, "qz.x"},
	{`SELECT x FROM qa p WHERE 10 IN (SELECT qz.x FROM (SELECT 5 AS k) qz)`, "qz.x"},
	{`SELECT (SELECT qz.x FROM (SELECT 5 AS k) qz) AS v FROM (SELECT * FROM qa) p`, "qz.x"},
	{`SELECT (SELECT qz.x FROM (SELECT 5 AS k) qz) AS v FROM qa p GROUP BY p.id, p.x`, "qz.x"},
}

func TestQualifiedOuterReferencePastSourceWithoutColumn(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range qualifiedFallbackSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range qualifiedFallbackAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range qualifiedFallbackErrors {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, "column") || !strings.Contains(got, tc.column) {
			t.Errorf("%s = %q, want a column-not-found error naming %q", tc.sql, got, tc.column)
		}
	}
	// A source whose columns its definition does not tell still shadows
	// the outer name (no proof the column is absent): unchanged.
	q := `SELECT (SELECT (SELECT qa.id) FROM JSON_TABLE('[1]', '$[*]' COLUMNS (k INT PATH '$')) qa) FROM qa ORDER BY 1`
	if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") {
		t.Errorf("%s = %q, want the inner JSON_TABLE to keep shadowing qa", q, got)
	}
}

// Over the MySQL protocol each accepted statement is prepared, executed and
// run as a text query; the errors fail at execution (MySQL already refuses
// them at prepare, #43's scope) with 1054.
func TestQualifiedOuterReferencePastSourceWithoutColumnOverProtocol(t *testing.T) {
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
	for _, q := range qualifiedFallbackSetup {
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
	for _, tc := range qualifiedFallbackAccepted {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
		} else {
			rows, err := stmt.QueryContext(ctx)
			if err != nil {
				t.Errorf("execute %s: %v", tc.sql, err)
			} else if got, err := collect(rows); err != nil || got != tc.want {
				t.Errorf("execute %s = %q (%v), want %q", tc.sql, got, err, tc.want)
			}
			_ = stmt.Close()
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
	}
	for _, tc := range qualifiedFallbackErrors {
		check := func(err error) string {
			var me *mysql.MySQLError
			if !errors.As(err, &me) {
				return fmt.Sprintf("error %v, want MySQL error 1054", err)
			}
			if me.Number != 1054 || string(me.SQLState[:]) != "42S22" || !strings.Contains(me.Message, tc.column) {
				return fmt.Sprintf("got %d %s %q, want 1054 42S22 naming %q", me.Number, me.SQLState[:], me.Message, tc.column)
			}
			return ""
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			var got string
			got, err = collect(rows)
			if err == nil || got != "" {
				// No row may reach the client before the error.
				t.Errorf("query %s: returned %q (%v), want 1054 and no rows", tc.sql, got, err)
				continue
			}
		}
		if msg := check(err); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			if msg := check(err); msg != "" {
				t.Errorf("prepare %s: %s", tc.sql, msg)
			}
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err == nil {
			var got string
			got, err = collect(rows)
			if err == nil || got != "" {
				t.Errorf("execute %s: returned %q (%v), want 1054 and no rows", tc.sql, got, err)
			}
		}
		if err != nil {
			if msg := check(err); msg != "" {
				t.Errorf("execute %s: %s", tc.sql, msg)
			}
		}
		_ = stmt.Close()
	}
}
