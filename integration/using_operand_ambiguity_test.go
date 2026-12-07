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

// A USING or NATURAL join matches each joined name against the columns of
// its two operands as they stand at that join
// (https://dev.mysql.com/doc/refman/8.4/en/join.html: the joined columns
// are coalesced, so an earlier USING/NATURAL merge gives its operand one
// column of the name). When an operand has the name twice, from tables an
// ON, CROSS or STRAIGHT join put side by side, MySQL refuses the statement
// with 1052 "Column 'id' in from clause is ambiguous" while it is prepared:
// before any row or result metadata, with empty tables, WHERE 1=0 and
// LIMIT 0 too, and before any error in the statement's other clauses.
// CobaltDB joined on one of the columns and returned rows. The wanted
// results are MySQL 8.4.13's and 8.0.46's (identical on both).

var usingOperandSetup = []string{
	`CREATE TABLE ua (id INT, x INT)`,
	`CREATE TABLE uc (id INT, y INT)`,
	`CREATE TABLE ub (id INT, z INT)`,
	`CREATE TABLE ud (w INT)`,
	`CREATE TABLE ue (id INT, x INT)`,
	`CREATE TABLE uf (x INT, id INT)`,
	`CREATE TABLE ug (w INT, id INT)`,
}

var usingOperandRows = []string{
	`INSERT INTO ua VALUES (1,10),(2,20)`,
	`INSERT INTO uc VALUES (1,100),(3,300)`,
	`INSERT INTO ub VALUES (1,1000),(2,2000)`,
	`INSERT INTO ud VALUES (7)`,
	`INSERT INTO ue VALUES (1,11)`,
	`INSERT INTO uf VALUES (11,1)`,
}

// usingOperandErrors all fail with 1052 for id in the from clause.
var usingOperandErrors = []string{
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) WHERE 1=0`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) LIMIT 0`,
	`SELECT * FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
	`SELECT ua.x FROM ua LEFT JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id LEFT JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id RIGHT JOIN ub USING (id)`,
	`SELECT x FROM ua CROSS JOIN uc JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id STRAIGHT_JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN ua t2 ON t2.id = ua.id JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id NATURAL JOIN ub`,
	`SELECT x FROM ua JOIN ub USING (id) JOIN uc ON uc.id = ua.id JOIN ue USING (id)`,
	`SELECT 1 FROM ub JOIN ua USING (id) JOIN uc USING (id) JOIN ue ON 1=1 NATURAL JOIN uf`,
	// Every name of the list is matched before a missing one is reported.
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ue USING (x, id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ue USING (id, x)`,
	`SELECT 1 FROM ua JOIN ue ON 1=1 JOIN uf USING (x, id)`,
	`SELECT 1 FROM ue JOIN ua ON 1=1 JOIN uf USING (x, id)`,
	`SELECT 1 FROM ua JOIN ue ON 1=1 NATURAL JOIN uf`,
	`SELECT 1 FROM ue JOIN ua ON 1=1 NATURAL JOIN uf`,
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (zz, id)`,
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id, zz)`,
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ug USING (w, id)`,
	`SELECT 1 FROM ud JOIN ua ON 1=1 JOIN uc ON 1=1 JOIN ug USING (w, id)`,
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id, id)`,
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (ID)`,
	"SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (`Id`)",
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) JOIN ue USING (zz)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) JOIN ue USING (x)`,
	// Parenthesized and derived operands.
	`SELECT x FROM ua JOIN (uc JOIN ub ON ub.id = uc.id) USING (id)`,
	`SELECT x FROM (ua JOIN uc ON uc.id = ua.id) JOIN ub USING (id)`,
	`SELECT x FROM ud JOIN (ua JOIN uc ON 1=1) ON 1=1 JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN (SELECT id, y FROM uc) d ON d.id = ua.id JOIN ub USING (id)`,
	`SELECT * FROM (SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)) d`,
	`SELECT x FROM ua JOIN uc ON 1=1 JOIN ub USING (id) JOIN (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)) d ON 1=1`,
	// The FROM clause is bound before the statement's other clauses.
	`SELECT nope FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.nope = ua.id JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) WHERE nope = 1`,
	// A nested query's FROM is bound where the query stands, before its own
	// clauses.
	`SELECT (SELECT COUNT(*) FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)) FROM ud`,
	`SELECT 1 FROM ud WHERE EXISTS (SELECT 1 FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id))`,
	`SELECT (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)), (SELECT nope) FROM ud`,
	`SELECT (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id) WHERE nope = 1) FROM ud`,
	`SELECT (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id) WHERE id = 1) FROM ud`,
	`SELECT w FROM ud WHERE w IN (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)) AND nope = 1`,
	`SELECT ud.w FROM ud JOIN ua ON 1=1 JOIN uc ON 1=1 WHERE EXISTS (SELECT 1 FROM ub JOIN ue USING (id) JOIN uf ON 1=1 JOIN uc USING (id))`,
	// Set operations and a CTE the statement reads.
	`SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id) UNION SELECT 2`,
	`SELECT 2 UNION SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)`,
	`WITH q AS (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)) SELECT * FROM q`,
}

// usingOperandDML are the same refusal in statements that change data.
var usingOperandDML = []string{
	`INSERT INTO ub SELECT 9, 9 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)`,
	`UPDATE ua JOIN uc ON uc.id = ua.id JOIN ub USING (id) SET ua.x = 5`,
	`DELETE ua FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
	`CREATE VIEW uv AS SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (id)`,
}

var usingOperandAccepted = []struct{ sql, want string }{
	// Genuine merges: an earlier USING gives its operand one id.
	{`SELECT x FROM ua JOIN uc USING (id) JOIN ub USING (id)`, "10"},
	{`SELECT x, y, z FROM ua JOIN uc USING (id) JOIN ub USING (id) ORDER BY x`, "10|100|1000"},
	{`SELECT x FROM ua JOIN uc USING (id) JOIN ud ON 1=1 JOIN ub USING (id)`, "10"},
	{`SELECT x FROM ua JOIN (uc JOIN ub USING (id)) USING (id)`, "10"},
	{`SELECT id FROM ua JOIN ub USING (id) ORDER BY id`, "1;2"},
	{`SELECT id, x, z FROM ua NATURAL JOIN ub ORDER BY id`, "1|10|1000;2|20|2000"},
	{`SELECT 1 FROM ua JOIN ub USING (id, id)`, "1;1"},
	// A source without the name is no competitor.
	{`SELECT x FROM ua JOIN (SELECT y FROM uc) d ON 1=1 JOIN ub USING (id) ORDER BY x`, "10;10;20;20"},
	{`SELECT x, y FROM ua JOIN ud ON 1=1 JOIN uc USING (id)`, "10|100"},
	// A comma starts a new operand (JOIN binds tighter than a comma).
	{`SELECT ua.x FROM ua, uc JOIN ub USING (id) ORDER BY ua.x`, "10;20"},
	{`SELECT y FROM ua, uc JOIN ub USING (id) ORDER BY y`, "100;100"},
	// Qualified ON joins.
	{`SELECT ua.x FROM ua JOIN uc ON uc.id = ua.id JOIN ub ON ub.id = ua.id ORDER BY ua.x`, "10"},
	{`SELECT ua.id, uc.y FROM ua JOIN uc ON uc.id = ua.id JOIN ub ON ub.id = uc.id`, "1|100"},
	// A CTE the statement does not read is not bound.
	{`WITH q AS (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id)) SELECT 3`, "3"},
}

// usingOperandOtherErrors fail, but not with this 1052: a name the left
// operand repeats but the right one lacks is a missing name (MySQL's 1054),
// a comma ends the ambiguous operand, and an unknown column bound first (a
// select item before the nested query, a derived table's body) is
// reported first (MySQL: 1054 for nope).
var usingOperandOtherErrors = []string{
	`SELECT w, nope FROM ud WHERE w IN (SELECT 1 FROM ua JOIN uc ON 1=1 JOIN ub USING (id))`,
	`SELECT x FROM (SELECT nope FROM ud) d JOIN ua ON 1=1 JOIN uc ON 1=1 JOIN ub USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ud USING (id)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id JOIN ub USING (zz)`,
	`SELECT x FROM ua JOIN uc ON uc.id = ua.id, ub JOIN ue USING (id)`,
}

const usingOperandEngineText = "Column 'id' in from clause is ambiguous"

func TestUsingOperandAmbiguity(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range usingOperandSetup {
		mustExec(t, db, ctx, q)
	}
	checkErrors := func(stage string) {
		for _, q := range usingOperandErrors {
			if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") || !strings.HasSuffix(got, usingOperandEngineText) {
				t.Errorf("%s: %s = %q, want an error ending in %q", stage, q, got, usingOperandEngineText)
			}
		}
		for _, q := range usingOperandDML {
			_, err := db.Exec(ctx, q)
			if err == nil || !strings.HasSuffix(err.Error(), usingOperandEngineText) {
				t.Errorf("%s: %s = %v, want an error ending in %q", stage, q, err, usingOperandEngineText)
			}
		}
	}
	checkErrors("empty tables")
	for _, q := range usingOperandRows {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range usingOperandAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, q := range usingOperandOtherErrors {
		if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") || strings.HasSuffix(got, usingOperandEngineText) {
			t.Errorf("%s = %q, want an error other than %q", q, got, usingOperandEngineText)
		}
	}
	checkErrors("with rows")
	// The refused statements changed nothing.
	if got := rowsToStr(t, db, ctx, `SELECT (SELECT COUNT(*) FROM ub), (SELECT SUM(x) FROM ua), (SELECT COUNT(*) FROM information_schema.views WHERE table_name = 'uv')`); got != "2|30|0" {
		t.Errorf("tables after the refused statements = %q, want 2|30|0", got)
	}
}

// Over the MySQL protocol COM_STMT_PREPARE refuses the statement before
// any metadata, and the text query fails with the same error and no rows.
func TestUsingOperandAmbiguityOverProtocol(t *testing.T) {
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
	for _, q := range usingOperandSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	const wantText = "Column 'id' in from clause is ambiguous"
	check := func(err error) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1052", err)
		}
		if me.Number != 1052 || string(me.SQLState[:]) != "23000" || me.Message != wantText {
			return fmt.Sprintf("got %d %s %q, want 1052 23000 %q", me.Number, me.SQLState[:], me.Message, wantText)
		}
		return ""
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
	checkErrors := func(stage string) {
		for _, q := range usingOperandErrors {
			stmt, err := db.PrepareContext(ctx, q)
			if err == nil {
				_ = stmt.Close()
				t.Errorf("%s: prepare %s: succeeded, want 1052 from COM_STMT_PREPARE", stage, q)
			} else if msg := check(err); msg != "" {
				t.Errorf("%s: prepare %s: %s", stage, q, msg)
			}
			rows, err := db.QueryContext(ctx, q)
			if err == nil {
				var got string
				got, err = collect(rows)
				if err == nil {
					t.Errorf("%s: query %s: returned %q, want 1052", stage, q, got)
					continue
				}
			}
			if msg := check(err); msg != "" {
				t.Errorf("%s: query %s: %s", stage, q, msg)
			}
		}
		for _, q := range usingOperandDML {
			if _, err := db.ExecContext(ctx, q); err == nil {
				t.Errorf("%s: exec %s: succeeded, want 1052", stage, q)
			} else if msg := check(err); msg != "" {
				t.Errorf("%s: exec %s: %s", stage, q, msg)
			}
		}
	}
	checkErrors("empty tables")
	for _, q := range usingOperandRows {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, tc := range usingOperandAccepted {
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
	for _, q := range usingOperandOtherErrors {
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			_, err = collect(rows)
		}
		var me *mysql.MySQLError
		if err == nil || (errors.As(err, &me) && me.Message == wantText) {
			t.Errorf("query %s: %v, want an error other than %q", q, err, wantText)
		}
	}
	checkErrors("with rows")
	// The refused statements changed nothing.
	rows, err := db.QueryContext(ctx, `SELECT (SELECT COUNT(*) FROM ub), (SELECT SUM(x) FROM ua), (SELECT COUNT(*) FROM information_schema.views WHERE table_name = 'uv')`)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := collect(rows); err != nil || got != "2|30|0" {
		t.Errorf("tables after the refused statements = %q (%v), want 2|30|0", got, err)
	}
}

// usingOperandOrderShapes are statements with a nested query whose FROM
// clause is ambiguous ({B}, over {T}'s rows) next to another reference:
// MySQL binds the field list item by item, then WHERE, ON, GROUP BY,
// HAVING and ORDER BY, a nested query where it stands with its FROM before
// its own clauses, and reports the first error. want is "1052" or
// "1054 <name> <clause>"; the results are MySQL 8.4.13's and 8.0.46's
// (identical), with rows and with empty tables, at COM_STMT_PREPARE and on
// the text query.
var usingOperandOrderShapes = []struct{ sql, want string }{
	{"SELECT (SELECT nosuch) AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT {B} AS b, (SELECT nosuch) AS a FROM {T}", "1052"},
	{"SELECT 1 FROM {T} WHERE nosuch = 1 AND EXISTS {B}", "1054 nosuch where clause"},
	{"SELECT 1 FROM {T} WHERE EXISTS {B} AND nosuch = 1", "1052"},
	{"SELECT 1 FROM {T} WHERE EXISTS {B}", "1052"},
	{"SELECT (SELECT x) AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT x + 1 AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT (SELECT w FROM td WHERE w = x) AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT @v AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT 1 AS q, (SELECT q) AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT {B} AS b, (SELECT q) AS a, 1 AS q FROM {T}", "1052"},
	{"SELECT nosuch AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT {B} AS b, nosuch AS a FROM {T}", "1052"},
	{"SELECT COUNT(nosuch) AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT (SELECT {T}.nosuch) AS a, {B} AS b FROM {T}", "1054 {T}.nosuch field list"},
	{"SELECT (SELECT zz.x) AS a, {B} AS b FROM {T}", "1054 zz.x field list"},
	{"SELECT (SELECT (SELECT nosuch)) AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT (SELECT nosuch FROM td) AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT (SELECT w FROM td WHERE nosuch = 1) AS a, {B} AS b FROM {T}", "1054 nosuch where clause"},
	{"SELECT (SELECT nosuch) + 1 AS a, {B} AS b FROM {T}", "1054 nosuch field list"},
	{"SELECT (SELECT nosuch) AS a, {B} AS b FROM {T} JOIN tb t2 ON t2.id = {T}.id", "1054 nosuch field list"},
	{"SELECT {B} AS b FROM {T} WHERE nosuch = 1", "1052"},
	{"SELECT 1 FROM {T} WHERE x IN (SELECT nosuch) AND EXISTS {B}", "1054 nosuch field list"},
	{"SELECT 1 FROM {T} WHERE (SELECT nosuch) = 1 AND EXISTS {B}", "1054 nosuch field list"},
	{"SELECT 1 FROM {T} WHERE x = 1 AND EXISTS {B}", "1052"},
	{"SELECT 1 FROM {T} WHERE nosuch = 1 GROUP BY {B}", "1054 nosuch where clause"},
	{"SELECT 1 FROM {T} WHERE EXISTS {B} GROUP BY nosuch", "1052"},
	{"SELECT 1 FROM {T} JOIN td ON nosuch = 1 WHERE EXISTS {B}", "1052"},
	{"SELECT 1 FROM {T} JOIN td ON EXISTS {B} WHERE nosuch = 1", "1054 nosuch where clause"},
	{"SELECT 1 FROM {T} HAVING nosuch = 1 AND EXISTS {B}", "1054 nosuch having clause"},
	{"SELECT 1 FROM {T} ORDER BY nosuch, {B}", "1054 nosuch order clause"},
	{"SELECT 1 FROM {T} WHERE EXISTS {B} ORDER BY nosuch", "1052"},
	// A qualified name passes a nearer source of its qualifier that lacks
	// the column and reads the outer one (#47), so it is no unknown column
	// and the later FROM ambiguity is reported; a name no source of the
	// qualifier has stays 1054.
	{"SELECT (SELECT p.x FROM (SELECT 5 AS k) p) + 0 AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT (SELECT p.x) AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT (SELECT p.k FROM (SELECT 5 AS k) p) AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT (SELECT p.x FROM td p) AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT (SELECT p.x FROM td p WHERE p.w = 5) AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT (SELECT (SELECT p.x FROM td p) FROM td q) AS a, {B} AS b FROM {T} p", "1052"},
	{"SELECT 1 FROM {T} p WHERE (SELECT p.x FROM (SELECT 5 AS k) p) = 1 AND EXISTS {B}", "1052"},
	{"SELECT (SELECT p.nosuch FROM (SELECT 5 AS k) p) AS a, {B} AS b FROM {T} p", "1054 p.nosuch field list"},
	{"SELECT (SELECT p.nosuch FROM td p) AS a, {B} AS b FROM {T} p", "1054 p.nosuch field list"},
	{"SELECT 1 FROM {T} p WHERE (SELECT p.nosuch FROM (SELECT 5 AS k) p) = 1 AND EXISTS {B}", "1054 p.nosuch field list"},
	// #54: a table with an alias is named by the alias only, so its base
	// name is unknown in an enclosing query's references, and the earlier
	// 1054 wins. Without an alias, through another reference without one,
	// or by an alias equal to the name, the base name stays visible.
	{"SELECT (SELECT {T}.x FROM td p) AS a, {B} AS b FROM {T} p", "1054 {T}.x field list"},
	{"SELECT (SELECT {T}.x) AS a, {B} AS b FROM {T} p", "1054 {T}.x field list"},
	{"SELECT (SELECT {T}.x FROM td {T}) AS a, {B} AS b FROM {T} p", "1054 {T}.x field list"},
	{"SELECT (SELECT {T}.x FROM {T} p2) AS a, {B} AS b FROM {T} p", "1054 {T}.x field list"},
	{"SELECT (SELECT td.w FROM td p) AS a, {B} AS b FROM {T}", "1054 td.w field list"},
	{"SELECT (SELECT {T}.x FROM td p) AS a, {B} AS b FROM {T} AS p JOIN tb ON tb.id = p.id", "1054 {T}.x field list"},
	{"SELECT (SELECT (SELECT {T}.x FROM td q) FROM td r) AS a, {B} AS b FROM {T} p", "1054 {T}.x field list"},
	{"SELECT 1 FROM {T} p WHERE (SELECT {T}.x) = 1 AND EXISTS {B}", "1054 {T}.x field list"},
	{"SELECT 1 FROM {T} p WHERE {T}.x = 1 AND EXISTS {B}", "1054 {T}.x where clause"},
	{"SELECT {B} AS b, (SELECT {T}.x FROM td p) AS a FROM {T} p", "1052"},
	{"SELECT (SELECT {T}.x FROM td) AS a, {B} AS b FROM {T}", "1052"},
	{"SELECT (SELECT {T}.x FROM td p) AS a, {B} AS b FROM {T} p, {T}", "1052"},
	{"SELECT (SELECT {T}.x FROM td p) AS a, {B} AS b FROM {T} {T}", "1052"},
	{"SELECT (SELECT p.x FROM td) AS a, {B} AS b FROM {T} p", "1052"},
}

var usingOperandOrderSetup = []string{
	`CREATE TABLE ta (id INT, x INT)`, `CREATE TABLE tb (id INT, y INT)`, `CREATE TABLE tc (id INT, z INT)`,
	`CREATE TABLE td (w INT)`,
	`CREATE TABLE ea (id INT, x INT)`, `CREATE TABLE eb (id INT, y INT)`, `CREATE TABLE ec (id INT, z INT)`,
	`INSERT INTO ta VALUES (1,10),(2,20)`, `INSERT INTO tb VALUES (1,100),(2,200)`,
	`INSERT INTO tc VALUES (1,7)`, `INSERT INTO td VALUES (5)`,
}

type usingOrderCase struct {
	sql, engineText, wireText string
	code                      uint16
	state                     string
}

// usingOperandOrderCases expands the shapes over the populated tables (ta,
// tb, tc) and the empty ones (ea, eb, ec).
func usingOperandOrderCases() []usingOrderCase {
	var out []usingOrderCase
	for _, src := range [][4]string{{"ta", "tb", "tc"}, {"ea", "eb", "ec"}} {
		t, u, v := src[0], src[1], src[2]
		bad := fmt.Sprintf("(SELECT 1 FROM %s JOIN %s ON %s.id = %s.id JOIN %s USING (id))", t, u, t, u, v)
		for _, sh := range usingOperandOrderShapes {
			q := strings.ReplaceAll(strings.ReplaceAll(sh.sql, "{B}", bad), "{T}", t)
			want := strings.ReplaceAll(sh.want, "{T}", t)
			if want == "1052" {
				out = append(out, usingOrderCase{q, usingOperandEngineText, "Column 'id' in from clause is ambiguous", 1052, "23000"})
				continue
			}
			parts := strings.SplitN(want, " ", 3)
			msg := fmt.Sprintf("Unknown column '%s' in '%s'", parts[1], parts[2])
			out = append(out, usingOrderCase{q, msg, msg, 1054, "42S22"})
		}
	}
	return out
}

func TestUsingOperandAmbiguityBindOrder(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range usingOperandOrderSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range usingOperandOrderCases() {
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.HasSuffix(got, tc.engineText) {
			t.Errorf("%s = %q, want an error ending in %q", tc.sql, got, tc.engineText)
		}
	}
}

func TestUsingOperandAmbiguityBindOrderOverProtocol(t *testing.T) {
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
	for _, q := range usingOperandOrderSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, tc := range usingOperandOrderCases() {
		check := func(err error) string {
			var me *mysql.MySQLError
			if !errors.As(err, &me) {
				return fmt.Sprintf("error %v, want MySQL error %d", err, tc.code)
			}
			if me.Number != tc.code || string(me.SQLState[:]) != tc.state || me.Message != tc.wireText {
				return fmt.Sprintf("got %d %s %q, want %d %s %q", me.Number, me.SQLState[:], me.Message, tc.code, tc.state, tc.wireText)
			}
			return ""
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want %d from COM_STMT_PREPARE", tc.sql, tc.code)
		} else if msg := check(err); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
			if err == nil {
				t.Errorf("query %s: succeeded, want %d", tc.sql, tc.code)
				continue
			}
		}
		if msg := check(err); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
}
