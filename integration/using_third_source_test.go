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

// A USING or NATURAL join gives its joined name one result column
// (https://dev.mysql.com/doc/refman/8.4/en/join.html), but a table outside
// the merge with the same column (an ON join, a comma) is a second
// candidate, so an unqualified reference to the name in the statement's own
// clauses is MySQL's 1052, raised when the statement is prepared: before
// any row or result metadata, with WHERE 1=0, LIMIT 0 and empty tables
// too. CobaltDB substituted the merged column and returned rows. MySQL
// binds the field list, WHERE, ON, GROUP BY, HAVING and ORDER BY in that
// order; a SELECT alias (or a select item of that name) hides the name for
// a bare GROUP BY or ORDER BY item and in HAVING outside aggregates, but
// not in WHERE, the field list or an expression of GROUP BY/ORDER BY. The
// wanted results are MySQL 8.4.13's and 8.0.46's (identical on both).

var usingThirdSetup = []string{
	`CREATE TABLE ta (id INT PRIMARY KEY, x INT)`,
	`CREATE TABLE tb (id INT PRIMARY KEY, y INT)`,
	`CREATE TABLE tc (id INT PRIMARY KEY, z INT)`,
	`CREATE TABLE te1 (id INT PRIMARY KEY)`,
	`CREATE TABLE te2 (id INT PRIMARY KEY)`,
	`CREATE TABLE te3 (id INT PRIMARY KEY)`,
	`INSERT INTO ta VALUES (1,10),(2,20),(3,30)`,
	`INSERT INTO tb VALUES (1,100),(2,200),(4,400)`,
	`INSERT INTO tc VALUES (1,7),(2,8)`,
}

var usingThirdAccepted = []struct{ sql, want string }{
	// Qualified references and names only one source has.
	{`SELECT ta.id, tb.id, tc.id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY ta.id`, "1|1|1;2|2|2"},
	{`SELECT tc.id, x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY tc.id`, "1|10;2|20"},
	{`SELECT x, z FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE z > 0 ORDER BY x`, "10|7;20|8"},
	{`SELECT x FROM ta JOIN tb USING (id) LEFT JOIN tc ON tc.id = ta.id ORDER BY x`, "10;20"},
	{`SELECT * FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY ta.id`, "1|10|100|1|7;2|20|200|2|8"},
	// Genuine two-source and chained merges, preserved rows included.
	{`SELECT id FROM ta JOIN tb USING (id) ORDER BY id`, "1;2"},
	{`SELECT id FROM ta LEFT JOIN tb USING (id) ORDER BY id`, "1;2;3"},
	{`SELECT id FROM ta RIGHT JOIN tb USING (id) ORDER BY id`, "1;2;4"},
	{`SELECT id FROM ta JOIN tb USING (id) JOIN tc USING (id) ORDER BY id`, "1;2"},
	{`SELECT x FROM ta NATURAL JOIN tb NATURAL JOIN tc WHERE id = 1`, "10"},
	{`SELECT id FROM ta JOIN tb USING (id) WHERE id IN (SELECT id FROM tc) ORDER BY id`, "1;2"},
	// A SELECT alias or select item of the name hides it where MySQL
	// resolves the select list first.
	{`SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id`, "10;20"},
	{`SELECT ta.x AS ID FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY Id DESC`, "20;10"},
	{`SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id ORDER BY 1`, "10;20"},
	{`SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id HAVING id > 0 ORDER BY 1`, "10;20"},
	{`SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id HAVING id + 1 > 0 ORDER BY 1`, "10;20"},
	{`SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id HAVING id > 0 ORDER BY id`, "10;20"},
	{`SELECT ta.id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id`, "1;2"},
	{`SELECT tc.id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id DESC`, "2;1"},
	{`SELECT ta.id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id ORDER BY 1`, "1;2"},
	{`SELECT COUNT(*) FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY ta.id HAVING id > 0`, "1;1"},
	// A nearer scope's column is not the outer name.
	{`SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE EXISTS (SELECT 1 FROM tc c2 WHERE c2.id = id) ORDER BY x`, "10;20"},

	// Window specifications (#51): a bare name naming a select item that
	// reads the merged column is that item.
	{`SELECT ta.id AS id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|10;2|20"},
	{`SELECT tc.id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|10;2|20"},
	{`SELECT ta.id, ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS r FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|1;2|1"},
	{`SELECT ta.id AS ID, SUM(x) OVER (ORDER BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|10;2|30"},
	{`SELECT SUM(x) OVER (PARTITION BY ta.id ORDER BY tc.id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "10;20"},
	{`SELECT SUM(x) OVER (PARTITION BY z ORDER BY x) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "10;20"},
	{`SELECT SUM(x) OVER (ORDER BY id) AS s FROM ta JOIN tb USING (id) ORDER BY 1`, "10;30"},
	{`SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta NATURAL JOIN tb ORDER BY 1`, "10;20"},
	{`SELECT id, SUM(x) OVER (ORDER BY id DESC) AS s FROM ta JOIN tb USING (id) JOIN tc USING (id) ORDER BY 1`, "1|30;2|20"},
	{`SELECT ta.*, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|10|10;2|20|20"},
	{`SELECT tb.*, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|100|10;2|200|20"},
	{`SELECT ta.id, ta.id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY 1`, "1|1|10;2|2|20"},
}

// usingThirdErrors fail with 1052 naming clause, with 1247 for forward or
// with 1054 for unknown, whether or not a row is read.
var usingThirdErrors = []struct {
	sql, name, clause string
	forward, unknown  bool
}{
	{sql: `SELECT id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE 1=0`, clause: "field list"},
	{sql: `SELECT id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id LIMIT 0`, clause: "field list"},
	{sql: `SELECT id FROM te1 JOIN te2 USING (id) JOIN te3 ON te3.id = te1.id`, clause: "field list"},
	{sql: `SELECT id FROM ta JOIN tb USING (id), tc`, clause: "field list"},
	{sql: `SELECT id FROM tc, ta JOIN tb USING (id)`, clause: "field list"},
	{sql: `SELECT id FROM ta NATURAL JOIN tb JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT id FROM ta NATURAL JOIN tb, tc`, clause: "field list"},
	{sql: `SELECT id + 1 FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT DISTINCT id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT MAX(id) FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT x AS id, id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT (SELECT 1) AS q, id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT ID FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "ID", clause: "field list"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id = 1 AND 1=0`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id IS NULL`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id IN (1, 2)`, clause: "where clause"},
	{sql: `SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT y FROM ta JOIN tb USING (id) JOIN tc ON tc.z = ta.x WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON TRUE WHERE x = 10 AND id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN (SELECT id FROM tc) d ON d.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta LEFT JOIN tb USING (id) RIGHT JOIN tc ON tc.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM (ta JOIN tb USING (id)) JOIN tc ON tc.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON id = tc.id`, clause: "on clause"},
	{sql: `SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON id = tc.id`, clause: "on clause"},
	{sql: `SELECT COUNT(*) FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id`, clause: "group statement"},
	{sql: `SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id + 1`, clause: "group statement"},
	{sql: `SELECT COUNT(*) FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id HAVING MAX(id) > 0`, clause: "having clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id`, clause: "order clause"},
	{sql: `SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id + 1`, clause: "order clause"},
	{sql: `SELECT ta.x AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY ABS(id)`, clause: "order clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY MAX(id)`, clause: "order clause"},
	// The reference bound first decides.
	{sql: `SELECT id FROM ta JOIN tb USING (id) JOIN tc ON id = tc.id`, clause: "field list"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON id = tc.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id = 1 GROUP BY id ORDER BY id`, clause: "where clause"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id ORDER BY id`, clause: "group statement"},
	{sql: `SELECT id, (SELECT w) AS q, 1 AS w FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT (SELECT w) AS q, id, 1 AS w FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "w", forward: true},
	// Window specifications (#51) are bound after every other clause:
	// windows in order, each PARTITION BY before its ORDER BY. A bare name
	// naming a select item that is not the merged column is MySQL's 1054.
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE 1=0`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id LIMIT 0`, clause: "window partition by"},
	{sql: `SELECT COUNT(*) OVER (PARTITION BY id) AS s FROM te1 JOIN te2 USING (id) JOIN te3 ON te3.id = te1.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (ORDER BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by"},
	{sql: `SELECT COUNT(*) OVER (ORDER BY id) AS s FROM te1 JOIN te2 USING (id) JOIN te3 ON te3.id = te1.id`, clause: "window order by"},
	{sql: `SELECT ROW_NUMBER() OVER (PARTITION BY x ORDER BY id DESC) AS r FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by"},
	{sql: `SELECT ROW_NUMBER() OVER (ORDER BY ABS(id)) AS r FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by"},
	{sql: `SELECT ta.id AS id, SUM(x) OVER (PARTITION BY id + 0) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY x) AS s1, SUM(x) OVER (PARTITION BY ID) AS s2 FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "ID", clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta NATURAL JOIN tb JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id), tc`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM tc, ta JOIN tb USING (id)`, clause: "window partition by"},
	{sql: `SELECT x FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY SUM(x) OVER (PARTITION BY id)`, clause: "window partition by"},
	{sql: `SELECT SUM(SUM(x)) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY x`, clause: "window partition by"},
	{sql: `SELECT (SELECT 1) AS q, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS r FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (ORDER BY id) AS s1, SUM(x) OVER (PARTITION BY id) AS s2 FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by"},
	{sql: `SELECT id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "field list"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE id = 1`, clause: "where clause"},
	{sql: `SELECT COUNT(*) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY id`, clause: "group statement"},
	{sql: `SELECT COUNT(*) OVER (PARTITION BY x) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id GROUP BY x HAVING MAX(id) > 0`, clause: "having clause"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY id`, clause: "order clause"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id, ta.nosuch) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id ORDER BY nosuch) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s, nosuch FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "nosuch", clause: "field list", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id WHERE nosuch = 1`, name: "nosuch", clause: "where clause", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id ORDER BY nosuch`, name: "nosuch", clause: "order clause", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY ta.nosuch, id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "ta.nosuch", clause: "window partition by", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY nosuch ORDER BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "nosuch", clause: "window partition by", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY x ORDER BY nosuch) AS s1, SUM(x) OVER (PARTITION BY id) AS s2 FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, name: "nosuch", clause: "window order by", unknown: true},
	{sql: `SELECT ta.x AS id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by", unknown: true},
	{sql: `SELECT 1 AS id, SUM(x) OVER (ORDER BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by", unknown: true},
	{sql: `SELECT SUM(x) OVER (PARTITION BY id) AS id FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by", unknown: true},
	{sql: `SELECT ta.x AS id, ta.x AS id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by", unknown: true},
	// Select items reading two columns of the name, or a column and another
	// item, leave a bare window name ambiguous.
	{sql: `SELECT ta.id, tc.id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT ta.*, tc.id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT ta.*, x AS id, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT *, SUM(x) OVER (PARTITION BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window partition by"},
	{sql: `SELECT x AS id, ta.id, SUM(x) OVER (ORDER BY id) AS s FROM ta JOIN tb USING (id) JOIN tc ON tc.id = ta.id`, clause: "window order by"},
}

func usingThirdTexts(sql, name, clause string, forward, unknown bool) (engineText, wireText string, code uint16, state string) {
	if name == "" {
		name = "id"
	}
	if unknown {
		msg := fmt.Sprintf("Unknown column '%s' in '%s'", name, clause)
		return msg, msg, 1054, "42S22"
	}
	if forward {
		msg := fmt.Sprintf("Reference '%s' not supported (forward reference in item list)", name)
		return msg, msg, 1247, "42S22"
	}
	return fmt.Sprintf("ambiguous column name: %s in %s", name, clause),
		fmt.Sprintf("Column '%s' in %s is ambiguous", name, clause), 1052, "23000"
}

func TestUsingMergedNameAgainstThirdSource(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range usingThirdSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range usingThirdAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range usingThirdErrors {
		want, _, _, _ := usingThirdTexts(tc.sql, tc.name, tc.clause, tc.forward, tc.unknown)
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.HasSuffix(got, want) {
			t.Errorf("%s = %q, want an error ending in %q", tc.sql, got, want)
		}
	}
}

// Over the MySQL protocol COM_STMT_PREPARE (go-sql-driver's Prepare sends
// only that command) refuses the statement before any metadata, and the
// text query fails with the same error and no rows.
func TestUsingMergedNameAgainstThirdSourceOverProtocol(t *testing.T) {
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
	for _, q := range usingThirdSetup {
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
	for _, tc := range usingThirdAccepted {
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
	for _, tc := range usingThirdErrors {
		_, wantText, wantCode, wantState := usingThirdTexts(tc.sql, tc.name, tc.clause, tc.forward, tc.unknown)
		check := func(err error) string {
			var me *mysql.MySQLError
			if !errors.As(err, &me) {
				return fmt.Sprintf("error %v, want MySQL error %d", err, wantCode)
			}
			if me.Number != wantCode || string(me.SQLState[:]) != wantState || me.Message != wantText {
				return fmt.Sprintf("got %d %s %q, want %d %s %q", me.Number, me.SQLState[:], me.Message, wantCode, wantState, wantText)
			}
			return ""
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want %d from COM_STMT_PREPARE", tc.sql, wantCode)
		} else if msg := check(err); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			var got string
			got, err = collect(rows)
			if err == nil {
				t.Errorf("query %s: returned %q, want %d", tc.sql, got, wantCode)
				continue
			}
		}
		if msg := check(err); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
}
