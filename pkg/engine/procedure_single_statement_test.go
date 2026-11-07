package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// MySQL lets a procedure's body be a single statement, without
// BEGIN ... END, and allows characteristics between the parameter list
// and the body: [NOT] DETERMINISTIC, COMMENT 'x', SQL SECURITY ...,
// {CONTAINS SQL | NO SQL | READS SQL DATA | MODIFIES SQL DATA},
// LANGUAGE SQL. All of these failed to parse, or created a procedure with
// no body. @@sql_mode reported "" although the engine refuses bad values
// as STRICT_TRANS_TABLES does (Django warns without it).
func TestProcedureSingleStatementBodyAndCharacteristics(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10), (2, 20)",
		"CREATE PROCEDURE p2(IN x INT) UPDATE t SET v = v + x",
		"CREATE PROCEDURE p3(IN x INT) DETERMINISTIC COMMENT 'adds' SQL SECURITY INVOKER MODIFIES SQL DATA BEGIN UPDATE t SET v = v + x WHERE id = 1; END",
		"CREATE PROCEDURE p5() CONTAINS SQL LANGUAGE SQL NO SQL NOT DETERMINISTIC READS SQL DATA SELECT 5",
		"CALL p2(1)",
		"CALL p3(100)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			cols := rows.Columns()
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	if got := query("SELECT * FROM t ORDER BY id"); got != "1 111|2 21" {
		t.Errorf("after the calls: %s", got)
	}
	if got := query("CALL p5()"); got != "5" {
		t.Errorf("CALL p5(): %s", got)
	}
	if got := query("SELECT @@sql_mode"); got != catalog.DefaultSQLMode || !strings.Contains(got, "STRICT_TRANS_TABLES") {
		t.Errorf("@@sql_mode = %q", got)
	}
}
