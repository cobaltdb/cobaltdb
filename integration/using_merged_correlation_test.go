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

// A USING or NATURAL join has one result column per joined name
// (https://dev.mysql.com/doc/refman/8.4/en/join.html: COALESCE(a.c, b.c),
// the preserved side's value for LEFT and RIGHT joins), so a correlated
// subquery at any depth reads an unqualified merged name as that column.
// CobaltDB substituted the merged column in the outer query's own clauses
// only; a nested reference counted both sides' columns and failed with 1052.
// A table outside the merge with the same name (an ON join, a comma) still
// makes the name ambiguous, before any row is read. The wanted results are
// MySQL 8.4.13's and 8.0.46's (identical on both).

var usingMergedSetup = []string{
	`CREATE TABLE ua (id INT PRIMARY KEY, x INT)`,
	`CREATE TABLE ub (id INT PRIMARY KEY, y INT)`,
	`CREATE TABLE uc (id INT PRIMARY KEY, z INT)`,
	`INSERT INTO ua VALUES (1,10),(2,20),(3,30)`,
	`INSERT INTO ub VALUES (1,100),(2,200),(4,400)`,
	`INSERT INTO uc VALUES (1,7)`,
}

var usingMergedAccepted = []struct{ sql, want string }{
	// Populated USING and NATURAL forms, one and two levels down.
	{`SELECT (SELECT (SELECT id)) FROM ua p JOIN ua q USING (id) ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT (SELECT id)) FROM ua p NATURAL JOIN ua q ORDER BY 1`, "1;2;3"},
	{`SELECT (SELECT id) FROM ua JOIN ub USING (id) ORDER BY 1`, "1;2"},
	{`SELECT (SELECT (SELECT id)) FROM ua JOIN ub USING (id) ORDER BY 1`, "1;2"},
	{`SELECT id, (SELECT (SELECT id)) FROM ua JOIN ub USING (id) WHERE id > 1 ORDER BY id`, "2|2"},
	// Unmatched rows read the preserved side.
	{`SELECT ua.id, ub.id, (SELECT (SELECT id)) FROM ua LEFT JOIN ub USING (id) ORDER BY ua.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ua.id, ub.id, (SELECT (SELECT id)) FROM ua RIGHT JOIN ub USING (id) ORDER BY ub.id`, "1|1|1;2|2|2;NULL|4|4"},
	{`SELECT ua.id, ub.id, (SELECT (SELECT id)) FROM ua NATURAL LEFT JOIN ub ORDER BY ua.id`, "1|1|1;2|2|2;3|NULL|3"},
	{`SELECT ua.id, ub.id, (SELECT (SELECT id)) FROM ua NATURAL RIGHT JOIN ub ORDER BY ub.id`, "1|1|1;2|2|2;NULL|4|4"},
	// Chained merges.
	{`SELECT (SELECT (SELECT id)) FROM ua JOIN ub USING (id) JOIN uc USING (id) ORDER BY 1`, "1"},
	{`SELECT (SELECT (SELECT id)) FROM ua LEFT JOIN ub USING (id) LEFT JOIN uc USING (id) ORDER BY 1`, "1;2;3"},
	// Qualified references keep each table's own value.
	{`SELECT (SELECT (SELECT ua.id)), (SELECT (SELECT ub.id)) FROM ua LEFT JOIN ub USING (id) ORDER BY ua.id`, "1|1;2|2;3|NULL"},
	{`SELECT (SELECT (SELECT ua.id)), (SELECT (SELECT ub.id)) FROM ua RIGHT JOIN ub USING (id) ORDER BY ub.id`, "1|1;2|2;NULL|4"},
	// The nearest scope wins over the merged column.
	{`SELECT (SELECT z FROM uc WHERE uc.id = id) FROM ua JOIN ub USING (id) ORDER BY ua.id`, "7;7"},
	{`SELECT (SELECT id FROM uc) FROM ua JOIN ub USING (id) ORDER BY ua.id`, "1;1"},
	{`SELECT (SELECT (SELECT id) FROM uc p) FROM ua p2 JOIN ub USING (id) ORDER BY 1`, "1;1"},
	{`SELECT y FROM ua RIGHT JOIN ub USING (id) WHERE EXISTS (SELECT 1 FROM uc WHERE (SELECT id) = 4) ORDER BY y`, ""},
	// IN and EXISTS forms.
	{`SELECT x FROM ua LEFT JOIN ub USING (id) WHERE EXISTS (SELECT 1 WHERE id = 3) ORDER BY x`, "30"},
	{`SELECT y FROM ua RIGHT JOIN ub USING (id) WHERE 4 IN (SELECT id) ORDER BY y`, "400"},
	// Grouped by the merged column.
	{`SELECT (SELECT (SELECT id)) AS v, COUNT(*) FROM ua LEFT JOIN ub USING (id) GROUP BY id ORDER BY 1`, "1|1;2|1;3|1"},
	// No rows.
	{`SELECT (SELECT (SELECT id)) FROM ua p JOIN ua q USING (id) WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT id)) FROM ua p JOIN ua q USING (id) LIMIT 0`, ""},
}

// usingMergedErrors are 1052 whether or not a row is read; clause names
// the clause of MySQL's message.
var usingMergedErrors = []struct{ sql, clause string }{
	{`SELECT (SELECT (SELECT id)) FROM ua JOIN ub USING (id) JOIN uc ON uc.id = ua.id ORDER BY 1`, "field list"},
	{`SELECT (SELECT (SELECT id)) FROM ua JOIN ub USING (id) JOIN uc ON uc.id = ua.id WHERE 1=0`, "field list"},
	{`SELECT (SELECT id) FROM ua JOIN ub USING (id), uc ORDER BY 1`, "field list"},
	{`SELECT (SELECT (SELECT id)) FROM ua NATURAL JOIN ub JOIN uc ON uc.id = ua.id WHERE 1=0`, "field list"},
	// Plain joins keep #11's behavior.
	{`SELECT (SELECT (SELECT id)) FROM ua p JOIN ua q ON p.id = q.id ORDER BY 1`, "field list"},
	{`SELECT (SELECT (SELECT id)) FROM ua p JOIN ua q ON p.id = q.id WHERE 1=0`, "field list"},
}

func TestUsingMergedColumnInCorrelatedSubqueries(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range usingMergedSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range usingMergedAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range usingMergedErrors {
		want := "ambiguous column name: id in " + tc.clause
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, want) {
			t.Errorf("%s = %q, want an error containing %q", tc.sql, got, want)
		}
	}
}

// Over the MySQL protocol COM_STMT_PREPARE (go-sql-driver's Prepare sends
// only that command) must accept or refuse each statement as MySQL does,
// and the prepared execution must return the text query's values.
func TestUsingMergedColumnPreparedAndText(t *testing.T) {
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
	for _, q := range usingMergedSetup {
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
	for _, tc := range usingMergedAccepted {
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
	isAmbiguity := func(err error, clause string) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1052", err)
		}
		want := fmt.Sprintf("Column 'id' in %s is ambiguous", clause)
		if me.Number != 1052 || string(me.SQLState[:]) != "23000" || me.Message != want {
			return fmt.Sprintf("got %d %s %q, want 1052 23000 %q", me.Number, me.SQLState[:], me.Message, want)
		}
		return ""
	}
	for _, tc := range usingMergedErrors {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1052 from COM_STMT_PREPARE", tc.sql)
		} else if msg := isAmbiguity(err, tc.clause); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_, err = collect(rows)
		}
		if msg := isAmbiguity(err, tc.clause); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
}
