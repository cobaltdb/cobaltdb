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

// A query nested in a scalar, EXISTS or IN subquery is bound where it
// stands, window specifications included, so the 1052 a USING/NATURAL
// merged name gives against a third source in its PARTITION BY or window
// ORDER BY (#51) is raised at prepare and whether or not a row is read
// (#58). CobaltDB returned NULL: the enclosing query collected the nested
// query's window functions as its own (query.CollectWindowExprs entered
// subqueries), computed them over its own rows and dropped the error, and
// nothing checked the nested window before a row was evaluated. The
// wanted results are MySQL 8.4.13's and 8.0.46's (identical on both).

var nestedWindowSetup = []string{
	`CREATE TABLE nwa (id INT, v INT)`,
	`CREATE TABLE nwb (id INT, x INT)`,
	`CREATE TABLE nwc (id INT, z INT)`,
	`CREATE TABLE nea (id INT, v INT)`,
	`CREATE TABLE neb (id INT, x INT)`,
	`CREATE TABLE nec (id INT, z INT)`,
	`INSERT INTO nwa VALUES (1,10),(2,20),(2,5)`,
	`INSERT INTO nwb VALUES (1,100),(2,200)`,
	`INSERT INTO nwc VALUES (1,7),(2,8)`,
}

// nestedWindowAccepted: qualified windows, a two-source merge, legitimately
// empty scalar subqueries, windows of subqueries next to the enclosing
// query's own, and same-level windows inside IN lists and CASE.
var nestedWindowAccepted = []struct{ sql, want string }{
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY nwa.id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id ORDER BY 1 LIMIT 1) AS s`, "10"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY nwa.id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id ORDER BY 1 LIMIT 1) AS s FROM nwa o`, "10;10;10"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY nwa.id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id WHERE 1 = 0) AS s`, "NULL"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY nea.id) FROM nea JOIN neb USING (id) JOIN nec ON nec.id = nea.id) AS s`, "NULL"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) ORDER BY 1 LIMIT 1) AS s`, "10"},
	{`SELECT o.v FROM nwa o WHERE EXISTS (SELECT SUM(v) OVER (PARTITION BY nwa.id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) ORDER BY o.v`, "5;10;20"},
	{`SELECT o.v FROM nwa o WHERE o.v IN (SELECT SUM(v) OVER (PARTITION BY nwa.id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) ORDER BY o.v`, "10"},
	{`SELECT o.v FROM nwa o WHERE o.v IN (SELECT SUM(v) OVER (PARTITION BY nwa.id ORDER BY nwc.id, v) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) ORDER BY o.v`, "5;10"},
	{`SELECT (SELECT COUNT(*) OVER () FROM nwb LIMIT 1) AS c FROM nwa o`, "2;2;2"},
	{`SELECT o.v, (SELECT SUM(x) OVER (ORDER BY x) FROM nwb LIMIT 1) AS t FROM nwa o ORDER BY o.v`, "5|100;10|100;20|100"},
	{`SELECT SUM(v) OVER () + (SELECT COUNT(*) FROM nwb) AS s FROM nwa`, "37;37;37"},
	{`SELECT SUM(v) OVER (PARTITION BY id) AS s, (SELECT MAX(x) OVER () FROM nwb LIMIT 1) AS m FROM nwa ORDER BY s`, "10|200;25|200;25|200"},
	{`SELECT v FROM nwa WHERE v > (SELECT MIN(x) OVER () FROM nwb LIMIT 1) / 20 ORDER BY v`, "10;20"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) WHERE nwa.id = o.id ORDER BY 1 LIMIT 1) AS s FROM nwb o ORDER BY o.id`, "10;25"},
	{`SELECT COUNT(*) FROM nwa o WHERE NOT EXISTS (SELECT ROW_NUMBER() OVER () FROM nea)`, "3"},
	// The enclosing query's own windows next to correlated scalar subqueries
	// whose windows vary by outer row: each subquery's window runs over its
	// own rows per outer row (MySQL 8.4.13 and 8.0.46 give these rows).
	// Before #58 the join form read 2 for v = 10: the subquery's window was
	// computed over the outer rows.
	{`SELECT o.id, o.v, SUM(o.v) OVER (PARTITION BY o.id) AS s, (SELECT COUNT(*) OVER () FROM nwb WHERE nwb.id <= o.id LIMIT 1) AS c FROM nwa o ORDER BY o.id, o.v`, "1|10|10|1;2|5|25|2;2|20|25|2"},
	{`SELECT o.v, SUM(o.v) OVER (ORDER BY o.v) + (SELECT SUM(x) OVER (PARTITION BY nwb.id) FROM nwb WHERE nwb.id = o.id LIMIT 1) AS t FROM nwa o ORDER BY o.v`, "5|205;10|115;20|235"},
	{`SELECT o.v, ROW_NUMBER() OVER (ORDER BY o.v DESC) AS r, (SELECT MAX(z) OVER (ORDER BY z) FROM nwc WHERE nwc.id = o.id LIMIT 1) AS m FROM nwa o ORDER BY o.v`, "5|3|8;10|2|7;20|1|8"},
	{`SELECT o.v, (SELECT SUM(b.x) OVER (ORDER BY b.x) FROM nwb b JOIN nwc c USING (id) WHERE b.id <= o.id ORDER BY 1 DESC LIMIT 1) AS t FROM nwa o ORDER BY o.v`, "5|300;10|100;20|300"},
	{`SELECT a.v, SUM(a.v) OVER () AS tot, (SELECT COUNT(*) OVER () FROM nwc WHERE nwc.id <= b.id LIMIT 1) AS c FROM nwa a JOIN nwb b ON b.id = a.id ORDER BY a.v`, "5|35|2;10|35|1;20|35|2"},
	// Windows in the same query block inside IN lists, CASE and BETWEEN are
	// still the query's own.
	{`SELECT (v IN (1, COUNT(*) OVER ())) + 0 AS i, CASE WHEN SUM(v) OVER () > 30 THEN 'big' ELSE 'small' END AS c, v FROM nwa ORDER BY v`, "0|big|5;0|big|10;0|big|20"},
	{`SELECT v, CASE WHEN v > AVG(v) OVER (PARTITION BY id) THEN 1 ELSE 0 END AS above, (v BETWEEN 1 AND MAX(v) OVER ()) + 0 AS b FROM nwa ORDER BY v`, "5|0|1;10|0|1;20|1|1"},
}

// nestedWindowErrors fail with 1052 naming clause, or 1054 for unknown.
var nestedWindowErrors = []struct {
	sql, name, clause string
	unknown           bool
}{
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nwa o`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (ORDER BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "id", "window order by", false},
	{`SELECT (SELECT SUM(v) OVER (ORDER BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nwa o`, "id", "window order by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nea JOIN neb USING (id) JOIN nec ON nec.id = nea.id LIMIT 1) AS s`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nea o`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nea JOIN neb USING (id) JOIN nec ON nec.id = nea.id LIMIT 1) AS s FROM nea o`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id WHERE 1 = 0) AS s`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 0) AS s`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nwa o WHERE 1 = 0`, "id", "window partition by", false},
	{`SELECT 1 FROM nwa o WHERE EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id)`, "id", "window partition by", false},
	{`SELECT 1 FROM nwa o WHERE EXISTS (SELECT SUM(v) OVER (ORDER BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id)`, "id", "window order by", false},
	{`SELECT EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) AS e`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o WHERE o.v IN (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id)`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o WHERE o.v IN (SELECT SUM(v) OVER (ORDER BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id)`, "id", "window order by", false},
	{`SELECT 10 IN (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) AS i`, "id", "window partition by", false},
	{`SELECT 1 FROM nea o WHERE EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nea JOIN neb USING (id) JOIN nec ON nec.id = nea.id)`, "id", "window partition by", false},
	{`SELECT o.v FROM nea o WHERE o.v IN (SELECT SUM(v) OVER (PARTITION BY id) FROM nea JOIN neb USING (id) JOIN nec ON nec.id = nea.id)`, "id", "window partition by", false},
	{`SELECT (SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1)) AS s`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER w FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id WINDOW w AS (PARTITION BY id) LIMIT 1) AS s`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o GROUP BY o.v HAVING (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) = 1`, "id", "window partition by", false},
	{`SELECT (SELECT id, SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "id", "field list", false},
	{`SELECT (SELECT id, SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nea o`, "id", "field list", false},
	{`SELECT (SELECT nosuch + SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "nosuch", "field list", true},
	{`SELECT (SELECT nosuch + SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nea o`, "nosuch", "field list", true},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) + nosuch FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "nosuch", "field list", true},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id WHERE nosuch = 1 LIMIT 1) AS s FROM nea o`, "nosuch", "where clause", true},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id WHERE id = 1 LIMIT 1) AS s`, "id", "where clause", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id ORDER BY nosuch LIMIT 1) AS s`, "nosuch", "order clause", true},
	{`SELECT (SELECT v AS id, SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "id", "window partition by", true},
	{`SELECT nosuch, (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nwa o`, "nosuch", "field list", true},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s, nosuch FROM nwa o`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) + nosuch AS s FROM nwa o`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o WHERE nosuch = 1 AND EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id)`, "nosuch", "where clause", true},
	{`SELECT o.v FROM nwa o WHERE EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) AND nosuch = 1`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o WHERE (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) = 1 AND nosuch = 1`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nwa o WHERE nosuch = 1`, "id", "window partition by", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM nea o WHERE nosuch = 1`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o WHERE EXISTS (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id) ORDER BY nosuch`, "id", "window partition by", false},
	{`SELECT o.v FROM nwa o ORDER BY (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1), nosuch`, "id", "window partition by", false},
	{`SELECT (SELECT id FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS t, (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "id", "field list", false},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s, (SELECT id FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS t`, "id", "window partition by", false},
	{`SELECT (SELECT nosuch FROM nwa LIMIT 1) AS t, (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s`, "nosuch", "field list", true},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s, (SELECT nosuch FROM nwa LIMIT 1) AS t`, "id", "window partition by", false},
}

func TestNestedWindowBindingErrors(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range nestedWindowSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range nestedWindowAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range nestedWindowErrors {
		want, _, _, _ := usingThirdTexts(tc.sql, tc.name, tc.clause, false, tc.unknown)
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.HasSuffix(got, want) {
			t.Errorf("%s = %q, want an error ending in %q", tc.sql, got, want)
		}
	}
}

// Over the MySQL protocol: COM_STMT_PREPARE refuses the statement before
// any metadata and the text query fails with the same code, SQLSTATE and
// message; accepted statements return the same rows both ways.
func TestNestedWindowBindingErrorsOverProtocol(t *testing.T) {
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
	for _, q := range nestedWindowSetup {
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
	for _, tc := range nestedWindowAccepted {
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
	for _, tc := range nestedWindowErrors {
		_, wantText, wantCode, wantState := usingThirdTexts(tc.sql, tc.name, tc.clause, false, tc.unknown)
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
