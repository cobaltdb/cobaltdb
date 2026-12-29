package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestRangeErrorNamesExpression: MySQL 8.4's 1690 names the expression as
// written, columns qualified by database and table, never the operand
// values ('(`db`.`t`.`a` + 1)', not '(9223372036854775807 + 1)'); a
// literal past DOUBLE's range is 1367.
func TestRangeErrorNamesExpression(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, `CREATE TABLE r1 (id INT PRIMARY KEY, a BIGINT, d DOUBLE)`)
	mustExec(t, db, `CREATE TABLE r2 (id INT PRIMARY KEY, b BIGINT)`)
	mustExec(t, db, `INSERT INTO r1 VALUES (1, 9223372036854775807, 1e300)`)
	mustExec(t, db, `INSERT INTO r2 VALUES (1, 9223372036854775807)`)
	s := catalog.DefaultSchemaName
	cases := []struct{ sql, want string }{
		{`SELECT a + 1 FROM r1`, "BIGINT value is out of range in '(`" + s + "`.`r1`.`a` + 1)'"},
		{`SELECT t.a * 2 FROM r1 t`, "BIGINT value is out of range in '(`" + s + "`.`t`.`a` * 2)'"},
		{`SELECT r1.a + r2.b FROM r1 JOIN r2 ON r1.id = r2.id`, "BIGINT value is out of range in '(`" + s + "`.`r1`.`a` + `" + s + "`.`r2`.`b`)'"},
		{`SELECT a + b FROM r1 JOIN r2 USING (id)`, "BIGINT value is out of range in '(`" + s + "`.`r1`.`a` + `" + s + "`.`r2`.`b`)'"},
		{`SELECT d * 1e10 FROM r1`, "DOUBLE value is out of range in '(`" + s + "`.`r1`.`d` * 1e10)'"},
		{`SELECT -a - 2 FROM r1`, "BIGINT value is out of range in '(-(`" + s + "`.`r1`.`a`) - 2)'"},
		{`SELECT 1e300 * 1e300`, "DOUBLE value is out of range in '(1e300 * 1e300)'"},
		{`SELECT 9223372036854775807 + 1`, "BIGINT value is out of range in '(9223372036854775807 + 1)'"},
		{`SELECT 1 + 1e400`, "Illegal double '1e400' value found during parsing"},
		{`SELECT -1.8e308`, "Illegal double '1.8e308' value found during parsing"},
	}
	for _, c := range cases {
		rows, err := db.Query(context.Background(), c.sql)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want %q", c.sql, err, c.want)
		}
	}
	if _, err := db.Exec(context.Background(), `UPDATE r1 SET a = a + 1`); err == nil || !strings.Contains(err.Error(), "'(`"+s+"`.`r1`.`a` + 1)'") {
		t.Errorf("UPDATE: error %v, want the expression named", err)
	}
	var z float64
	if err := db.QueryRow(context.Background(), `SELECT 1e-400`).Scan(&z); err != nil || z != 0 {
		t.Errorf("SELECT 1e-400: %v %v, want 0", z, err)
	}
}
