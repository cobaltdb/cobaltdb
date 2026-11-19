package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTASExpressionColumnTypes pins the column types, nullability and
// defaults CREATE TABLE ... AS SELECT gives expressions over an empty
// table to MySQL 8.4's. ABS(i), ROUND(i), a DIV b, a % b, COALESCE(i, 0),
// CASE of literals and literals themselves were TEXT, ROUND/TRUNCATE of
// a DECIMAL, division and IFNULL of DECIMALs DECIMAL(65,s), and every
// expression column was nullable (a + 1 of a NOT NULL column is `bigint
// NOT NULL DEFAULT '0'` in MySQL).
func TestCTASExpressionColumnTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE src (a INT NOT NULL, x DECIMAL(5,2) NOT NULL, y DECIMAL(8,0), z DECIMAL(6,4), b BIGINT, f DOUBLE NOT NULL, s SMALLINT, v VARCHAR(5) NOT NULL)")
	mustExec(t, db, ctx, `CREATE TABLE dst AS SELECT ROUND(x,1) r1, ROUND(x,3) r2, ROUND(y,-2) r4, TRUNCATE(x,1) t1,
		ROUND(a,1) r6, ABS(a) a1, ABS(s) a2, CEIL(x) c1, x/3 d1, z/x d2, a DIV 3 v1, b DIV 2 v2, a%3 m1, x%2 m3,
		COALESCE(a,b) co1, IFNULL(x,z) co2, IF(a>0,a,b) i1, GREATEST(a,1) g1, ROUND(f,2) rf, CEIL(f) cf,
		3000000000 l1, 12 l2, -5 l3, 'héllo' s1, CASE a WHEN 1 THEN 'x' ELSE 'yy' END cs,
		a+1 e1, a/2 e4, a+b e5, CONCAT(v,'x') e6, LENGTH(v) e15, a > 1 e19, NULLIF(a, 1) nf FROM src`)
	want := map[string]string{
		"r1": "decimal(5,1) NO 0.0", "r2": "decimal(5,2) NO 0.00", "r4": "decimal(9,0) YES NULL",
		"t1": "decimal(4,1) NO 0.0", "r6": "bigint NO 0", "a1": "int NO 0", "a2": "int YES NULL",
		"c1": "bigint NO 0", "d1": "decimal(9,6) YES NULL", "d2": "decimal(12,8) YES NULL",
		"v1": "int YES NULL", "v2": "bigint YES NULL", "m1": "int YES NULL", "m3": "decimal(5,2) YES NULL",
		"co1": "bigint NO 0", "co2": "decimal(7,4) NO 0.0000", "i1": "bigint YES NULL", "g1": "int NO 0",
		"rf": "double NO 0", "cf": "double NO 0", "l1": "bigint NO 0", "l2": "int NO 0", "l3": "int NO 0",
		"s1": "varchar(5) NO ", "cs": "varchar(2) NO ", "e1": "bigint NO 0", "e4": "decimal(14,4) YES NULL",
		"e5": "bigint YES NULL", "e6": "varchar(6) YES NULL", "e15": "int NO 0", "e19": "int NO 0",
		"nf": "int YES NULL",
	}
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COALESCE(COLUMN_DEFAULT, 'NULL') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'dst' ORDER BY ORDINAL_POSITION")
	for _, row := range strings.Split(got, ";") {
		parts := strings.SplitN(row, "|", 2)
		if len(parts) != 2 {
			t.Fatalf("row %q", row)
		}
		desc := strings.ReplaceAll(parts[1], "|", " ")
		if w, ok := want[parts[0]]; !ok || desc != w {
			t.Errorf("%s: %s, want %s", parts[0], desc, w)
		}
	}
	// A SELECT without FROM: literals are NOT NULL.
	mustExec(t, db, ctx, "CREATE TABLE lit AS SELECT 5 AS x, 'ab' AS y, 1.5 AS z")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'lit' ORDER BY ORDINAL_POSITION"); got != "int|NO;varchar(2)|NO;decimal(2,1)|NO" {
		t.Errorf("literal columns = %s", got)
	}
	// CREATE TABLE LIKE copies the table COMMENT and ROW_FORMAT.
	mustExec(t, db, ctx, "CREATE TABLE l1 (id INT) COMMENT='demo' ROW_FORMAT=DYNAMIC")
	mustExec(t, db, ctx, "CREATE TABLE l2 LIKE l1")
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE l2"); !strings.Contains(got, "ROW_FORMAT=DYNAMIC COMMENT='demo'") {
		t.Errorf("SHOW CREATE TABLE l2 = %s", got)
	}
}
