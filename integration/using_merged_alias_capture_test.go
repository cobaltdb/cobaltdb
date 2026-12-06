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

// A correlated subquery reads an unqualified USING/NATURAL-merged name
// (https://dev.mysql.com/doc/refman/8.4/en/join.html: one result column,
// COALESCE of the joined columns, the preserved side's value for LEFT and
// RIGHT joins) from the nearest query that has the name
// (https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html).
// A source between the two named like one of the merged tables, without a
// column of that name, does not change that binding: MySQL returns the
// outer merged values. CobaltDB skipped its merged-column rewrite there (a
// qualified rewrite would have been captured by the inner alias) and the
// raw joined columns made the name 1052 at execution. A nearer column of
// the name still wins, two nearer ones are still 1052, and qualified
// references keep their own scope. The wanted results are MySQL 8.4.13's
// and 8.0.46's (identical on both).

var aliasCaptureSetup = []string{
	`CREATE TABLE ca (id INT PRIMARY KEY, x INT)`,
	`CREATE TABLE cb (id INT PRIMARY KEY, y INT)`,
	`CREATE TABLE cd (k INT)`,
	`INSERT INTO ca VALUES (1,10),(2,20),(3,30)`,
	`INSERT INTO cb VALUES (1,100),(2,200),(4,400)`,
	`INSERT INTO cd VALUES (9)`,
}

var aliasCaptureAccepted = []struct{ sql, want string }{
	// The reported shape, one and two levels below the shadowing source.
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT (SELECT id)) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT id FROM (SELECT 7 AS k) cb) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT id, (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) AS v FROM ca JOIN cb USING (id) ORDER BY id`, "1|1;2|2"},
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) p) FROM ca p JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) JOIN cd ON cd.k = 9 ORDER BY 1`, "1;2"},
	// Directly in the shadowing query, beside its own columns.
	{`SELECT (SELECT id FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT id + k FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "6;7"},
	{`SELECT (SELECT (SELECT id) FROM cd ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT id) FROM cd ca WHERE ca.k = 9) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
	// Outer joins: unmatched rows read the preserved side's value.
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca LEFT JOIN cb USING (id) ORDER BY ca.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) cb) FROM ca LEFT JOIN cb USING (id) ORDER BY ca.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) cb) FROM ca RIGHT JOIN cb USING (id) ORDER BY cb.id`, "1|1|1;2|2|2;NULL|4|4"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca RIGHT JOIN cb USING (id) ORDER BY cb.id`, "1|1|1;2|2|2;NULL|4|4"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) ca, (SELECT 6 AS j) cb) FROM ca LEFT JOIN cb USING (id) ORDER BY ca.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca NATURAL LEFT JOIN cb ORDER BY ca.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ca.id, cb.id, (SELECT (SELECT id) FROM (SELECT 5 AS k) cb) FROM ca NATURAL RIGHT JOIN cb ORDER BY cb.id`, "1|1|1;2|2|2;NULL|4|4"},
	// EXISTS and IN forms.
	{`SELECT x FROM ca JOIN cb USING (id) WHERE EXISTS (SELECT 1 FROM (SELECT 5 AS k) ca WHERE id = 2) ORDER BY x`, "20"},
	{`SELECT x FROM ca LEFT JOIN cb USING (id) WHERE 3 IN (SELECT id FROM cd ca) ORDER BY x`, "30"},
	{`SELECT x FROM ca LEFT JOIN cb USING (id) WHERE id IN (SELECT id FROM cd ca) ORDER BY x`, "10;20;30"},
	// A nearer column of the name wins; qualified references keep their
	// own scope.
	{`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS id) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "5;5"},
	{`SELECT (SELECT id FROM (SELECT 5 AS id) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "5;5"},
	{`SELECT (SELECT (SELECT ca.k) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "5;5"},
	{`SELECT (SELECT (SELECT cb.id) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id) ORDER BY 1`, "1;2"},
}

// aliasCaptureErrors stay 1052, naming the field list.
var aliasCaptureErrors = []string{
	`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS id) ca, (SELECT 6 AS id) cc) FROM ca JOIN cb USING (id) ORDER BY 1`,
	`SELECT (SELECT (SELECT id) FROM (SELECT 5 AS k) ca) FROM ca JOIN cb USING (id), ca cc ORDER BY 1`,
}

func TestUsingMergedNameAcrossShadowingAlias(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range aliasCaptureSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range aliasCaptureAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, q := range aliasCaptureErrors {
		want := "ambiguous column name: id in field list"
		if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, want) {
			t.Errorf("%s = %q, want an error containing %q", q, got, want)
		}
	}
}

// Over the MySQL protocol each statement is prepared (COM_STMT_PREPARE),
// executed (COM_STMT_EXECUTE) and run as a text query.
func TestUsingMergedNameAcrossShadowingAliasOverProtocol(t *testing.T) {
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
	for _, q := range aliasCaptureSetup {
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
	for _, tc := range aliasCaptureAccepted {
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
	isAmbiguity := func(err error) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1052", err)
		}
		want := "Column 'id' in field list is ambiguous"
		if me.Number != 1052 || string(me.SQLState[:]) != "23000" || me.Message != want {
			return fmt.Sprintf("got %d %s %q, want 1052 23000 %q", me.Number, me.SQLState[:], me.Message, want)
		}
		return ""
	}
	for _, q := range aliasCaptureErrors {
		stmt, err := db.PrepareContext(ctx, q)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1052 from COM_STMT_PREPARE", q)
		} else if msg := isAmbiguity(err); msg != "" {
			t.Errorf("prepare %s: %s", q, msg)
		}
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			_, err = collect(rows)
		}
		if msg := isAmbiguity(err); msg != "" {
			t.Errorf("query %s: %s", q, msg)
		}
	}
}
