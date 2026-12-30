package catalog

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Compare the parsed trees, excluding source spelling kept for display.
func catalogSQLTree(v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return catalogSQLTree(v.Elem())
	case reflect.Slice:
		out := make([]any, v.Len())
		for i := range out {
			out[i] = catalogSQLTree(v.Index(i))
		}
		return out
	case reflect.Struct:
		out := map[string]any{"kind": v.Type().Name()}
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			switch field.Name {
			case "RawSQL", "ColumnText", "BodyText", "ParamText":
				continue
			}
			if field.IsExported() {
				out[field.Name] = catalogSQLTree(v.Field(i))
			}
		}
		return out
	default:
		return v.Interface()
	}
}

func roundTripCatalogSQL(sql string) (string, error) {
	before, err := query.ParseStrict(sql)
	if err != nil {
		return "", fmt.Errorf("input: %w", err)
	}
	var text string
	switch s := before.(type) {
	case *query.CreateProcedureStmt:
		text = createProcedureSQL(s)
	case *query.CreateTriggerStmt:
		text = createTriggerSQL(s)
	case *query.CreateViewStmt:
		text = createViewSQL(s.Name, s.Query)
	case *query.CreateMaterializedViewStmt:
		text = createMaterializedViewSQL(s.Name, s.Query)
	default:
		text = statementToSQL(s)
	}
	after, err := query.ParseStrict(text)
	if err != nil {
		return text, err
	}
	a, b := catalogSQLTree(reflect.ValueOf(before)), catalogSQLTree(reflect.ValueOf(after))
	if !reflect.DeepEqual(a, b) {
		return text, fmt.Errorf("changed AST: %v vs %v", a, b)
	}
	return text, nil
}

func TestPersistenceRoundTrip(t *testing.T) {
	for _, sql := range []string{
		// Preserve GROUP BY WITH ROLLUP totals.
		"SELECT x,COUNT(*) FROM t GROUP BY x WITH ROLLUP",
		// Preserve SQL_CALC_FOUND_ROWS accounting.
		"SELECT SQL_CALC_FOUND_ROWS x FROM t LIMIT 2",
		// Preserve AS OF snapshot selection.
		"SELECT x FROM t AS OF SYSTEM TIME '2020-01-01'",
		// Preserve read locking mode, targets and wait policy.
		"SELECT x FROM t FOR SHARE",
		"SELECT x FROM t FOR UPDATE OF t",
		"SELECT x FROM t FOR UPDATE SKIP LOCKED",
		// Preserve explicit NULL positioning.
		"SELECT x FROM t ORDER BY x DESC NULLS FIRST",
		// Keep selected partitions on reads and writes.
		"SELECT x FROM t PARTITION (p1,p2)",
		"INSERT INTO t PARTITION (p1) VALUES (1)",
		"UPDATE t PARTITION (p1) SET x=1",
		"DELETE FROM t PARTITION (p1) WHERE x=2",
		// Keep LATERAL correlation.
		"SELECT a.x FROM t JOIN LATERAL (SELECT t.x) AS a ON 1=1",
		// Reconstruct positive, negative and scoped index hints.
		"SELECT x FROM t INDEXED BY ix",
		"SELECT x FROM t NOT INDEXED",
		"SELECT x FROM t FORCE INDEX FOR ORDER BY (ix)",
		// Preserve comma join precedence.
		"SELECT t.x FROM t,u JOIN v ON u.x=v.x",
		// Quote names and aliases in object, source and projection contexts.
		"SELECT x FROM t AS `a b`",
		"SELECT x FROM `a b`",
		"SELECT x AS `a b` FROM t",
		"SELECT `a b`.* FROM t AS `a b`",
		"CREATE VIEW `a b` AS SELECT x FROM t",
		"CREATE MATERIALIZED VIEW `a b` AS SELECT x FROM t",
		"CREATE TRIGGER tr BEFORE INSERT ON `a b` FOR EACH ROW BEGIN INSERT INTO u VALUES (1); END",
		// Serialize scalar SELECT expressions.
		"SELECT (SELECT MAX(x) FROM t)",
		// Serialize EXISTS and NOT EXISTS predicates.
		"SELECT NOT EXISTS (SELECT x FROM t)",
		// Serialize membership and quantified subqueries with the correct comparison.
		"SELECT x NOT IN (SELECT x FROM u) FROM t",
		"SELECT x > ALL (SELECT x FROM u) FROM t",
		// Reconstruct full-text MATCH arguments and mode.
		"SELECT MATCH(x) AGAINST ('fox' IN BOOLEAN MODE) FROM t",
		// Preserve bit literal semantics.
		"SELECT b'101'",
		// Keep string character set introducers.
		"SELECT _latin1'abc'",
		`SELECT _latin1'a\\b'`,
		// Escape JSON path strings on serialization.
		"SELECT x->'$.a\\\\b' FROM t",
		// Retain aggregate FILTER predicates.
		"SELECT SUM(x) FILTER (WHERE x>1) FROM t",
		// Keep GROUP_CONCAT input order and separator.
		"SELECT GROUP_CONCAT(x ORDER BY x DESC) FROM t",
		// Reconstruct window functions, partitions and frames.
		"SELECT ROW_NUMBER() OVER (PARTITION BY x ORDER BY y DESC) FROM t",
		// Round-trip positional parameters.
		"SELECT ? FROM t",
		// Serialize numeric vectors.
		"SELECT [1,2,3]",
		// Render DEFAULT in INSERT values.
		"INSERT INTO t(x) VALUES (DEFAULT)",
		// Retain delayed INSERT and REPLACE modes.
		"INSERT DELAYED INTO t VALUES (1)",
		// Serialize WITH definitions and their INSERT source.
		"INSERT INTO t WITH q AS (SELECT x FROM u) SELECT x FROM q",
		"WITH q AS (SELECT x FROM t) SELECT x FROM q",
		// Keep the target of DO NOTHING instead of widening it to IGNORE.
		"INSERT INTO t VALUES (1) ON CONFLICT(x) DO NOTHING",
		// Restore ON CONFLICT assignments and conditional updates.
		"INSERT INTO t VALUES (1) ON CONFLICT(x) DO UPDATE SET y=excluded.x",
		"INSERT INTO t VALUES (1) ON CONFLICT(x) DO UPDATE SET y=2 WHERE y<3",
		// Restore ON DUPLICATE KEY UPDATE and its incoming row aliases.
		"INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE x=x+1",
		"INSERT INTO t VALUES (1) AS incoming ON DUPLICATE KEY UPDATE x=incoming.x",
		"INSERT INTO t VALUES (1) AS incoming(a) ON DUPLICATE KEY UPDATE x=incoming.a",
		// Preserve UPDATE and DELETE IGNORE.
		"UPDATE IGNORE t SET x=1",
		"DELETE IGNORE FROM t WHERE x=1",
		// Enforce ordered, bounded UPDATE and DELETE row sets.
		"UPDATE t SET x=1 LIMIT 2",
		"UPDATE t SET x=1 ORDER BY x DESC",
		"DELETE FROM t LIMIT 2",
		"DELETE FROM t ORDER BY x DESC",
		// Preserve qualified assignment targets.
		"UPDATE t SET t.x=1",
		// Render UPDATE joins on the correct side of SET.
		"UPDATE t JOIN u ON t.x=u.x SET t.y=u.y",
		"UPDATE t,u SET t.x=1 WHERE t.x=u.x",
		// Keep TRUNCATE semantics.
		"TRUNCATE TABLE t",
		// Preserve joined DELETE predicates and avoid duplicating sources.
		"DELETE t FROM t JOIN u ON t.x=u.x",
		// Restore trigger SET NEW assignments.
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.x=2; END",
		// Retain trigger firing order.
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW FOLLOWS other BEGIN INSERT INTO u VALUES (1); END",
		// Serialize SIGNAL diagnostics.
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='bad'; END",
		// Retain declared parameter types and widths.
		"CREATE PROCEDURE p(IN a VARCHAR(15)) BEGIN SELECT a; END",
		// Restore nested procedure calls.
		"CREATE PROCEDURE p() BEGIN CALL q(2); END",
		// Restore SET variable assignments.
		"CREATE PROCEDURE p() BEGIN SET @x=2; END",
		// Preserve local declarations and defaults.
		"CREATE PROCEDURE p() BEGIN DECLARE n INT DEFAULT 2; END",
		// Serialize IF and ELSE branches.
		"CREATE PROCEDURE p() BEGIN IF x=1 THEN SELECT 4; ELSE SELECT 5; END IF; END",
		// Preserve WHILE guards and bodies.
		"CREATE PROCEDURE p() BEGIN WHILE x<3 DO SELECT x; END WHILE; END",
		// Preserve post-test REPEAT loops.
		"CREATE PROCEDURE p() BEGIN REPEAT SELECT x; UNTIL x=1 END REPEAT; END",
		// Reconstruct CASE statements.
		"CREATE PROCEDURE p() BEGIN CASE x WHEN 1 THEN SELECT 1; ELSE SELECT 0; END CASE; END",
		// Retain cursor declaration, open, fetch and close.
		"CREATE PROCEDURE p() BEGIN DECLARE cur CURSOR FOR SELECT x FROM t; END",
		"CREATE PROCEDURE p() BEGIN OPEN cur; END",
		"CREATE PROCEDURE p() BEGIN FETCH cur INTO a; END",
		"CREATE PROCEDURE p() BEGIN CLOSE cur; END",
		// Keep nested block boundaries.
		"CREATE PROCEDURE p() BEGIN BEGIN SELECT x; END; END",
		// Preserve handler action, conditions and body.
		"CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR NOT FOUND SET @x=1; END",
		// Reconstruct SELECT INTO destinations.
		"SELECT x INTO @a FROM t",
		// Preserve nested join groups.
		"SELECT t.x FROM t LEFT JOIN (u JOIN v ON u.x=v.x) ON t.x=u.x",
		// Preserve multi-target DELETE selection and non-target leading source.
		"DELETE t,u FROM t,u WHERE t.x=u.x",
		"DELETE u FROM t JOIN u ON t.x=u.x",
		// Preserve labeled LOOP, LEAVE and ITERATE.
		"CREATE PROCEDURE p() BEGIN outerloop: LOOP LEAVE outerloop; END LOOP; END",
		"CREATE PROCEDURE p() BEGIN outerloop: WHILE x<3 DO ITERATE outerloop; END WHILE; END",
		// Keep compound function bodies and RETURN statements.
		"CREATE FUNCTION f(a INTEGER) RETURNS INTEGER BEGIN DECLARE b INT DEFAULT 2; RETURN a+b; END",
		"CREATE FUNCTION f(a INTEGER) RETURNS INTEGER BEGIN IF a=0 THEN RETURN 2; END IF; RETURN a; END",
		// Restore GET DIAGNOSTICS items.
		"CREATE PROCEDURE p() BEGIN GET DIAGNOSTICS @n = NUMBER; END",
	} {
		t.Run(sql, func(t *testing.T) {
			if text, err := roundTripCatalogSQL(sql); err != nil {
				t.Fatalf("rendered %q: %v", text, err)
			}
		})
	}
}

// Exercise the actual fallback used by the catalog API when callers give
// it an AST without the original definition text.
func TestPersistenceRoundTripLoad(t *testing.T) {
	c := newTestCatalog(t)
	createTestTable(t, c, "t", []*query.ColumnDef{{Name: "x", Type: query.TokenInteger}})
	parse := func(s string) query.Statement {
		t.Helper()
		stmt, err := query.ParseStrict(s)
		if err != nil {
			t.Fatal(err)
		}
		return stmt
	}
	view := parse("SELECT x,ROW_NUMBER() OVER (ORDER BY x) AS n FROM t WHERE EXISTS (SELECT 1 FROM t)").(*query.SelectStmt)
	trigger := parse("CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.x=NEW.x+1").(*query.CreateTriggerStmt)
	proc := parse("CREATE PROCEDURE p(IN a VARCHAR(10)) BEGIN UPDATE t SET x=3 ORDER BY x DESC LIMIT 1; END").(*query.CreateProcedureStmt)
	if err := c.CreateView("ranked", view); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTrigger(trigger); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateProcedure(proc); err != nil {
		t.Fatal(err)
	}
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	restored := New(c.tree, c.pool, nil)
	if err := restored.Load(); err != nil {
		t.Fatal(err)
	}
	v, err := restored.GetView("ranked")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := restored.GetTrigger("tr")
	if err != nil {
		t.Fatal(err)
	}
	pr, err := restored.GetProcedure("p")
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]any{{view, v}, {trigger, tr}, {proc, pr}} {
		if !reflect.DeepEqual(catalogSQLTree(reflect.ValueOf(pair[0])), catalogSQLTree(reflect.ValueOf(pair[1]))) {
			t.Errorf("%T changed after Save and Load", pair[0])
		}
	}
}
