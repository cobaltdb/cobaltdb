package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// CREATE FUNCTION was not supported at all ("unexpected token after
// CREATE: FUNCTION"), so applications and dumps that define stored
// functions could not load. A function whose body is one RETURN expression
// (bare or in BEGIN ... END) now works:
//   - it is callable anywhere an expression is, with its parameters bound;
//   - its result is fitted to its RETURNS type;
//   - it persists, is listed by information_schema.ROUTINES and SHOW
//     FUNCTION STATUS, and is shown by SHOW CREATE FUNCTION;
//   - it is dropped by DROP FUNCTION and rolled back with its transaction.
//
// Results are MySQL 8.4's.
func TestStoredFunctions(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(dir+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE FUNCTION dbl(x INT) RETURNS INT DETERMINISTIC RETURN x * 2",
		"CREATE FUNCTION greet(n VARCHAR(20)) RETURNS VARCHAR(40) DETERMINISTIC RETURN CONCAT('hi ', n)",
		"CREATE FUNCTION half(x INT) RETURNS INT NO SQL BEGIN RETURN x / 2; END",
		"CREATE FUNCTION quad(x INT) RETURNS BIGINT RETURN dbl(dbl(x))",
		"CREATE FUNCTION loopy(x INT) RETURNS INT RETURN loopy(x)",
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 5), (2, 7)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(db *DB, sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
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
	for _, c := range []struct{ sql, want string }{
		{"SELECT dbl(21), greet('bob'), half(7), quad(3), DBL(1)", "42 hi bob 4 12 2"},
		{"SELECT id, dbl(v) FROM t WHERE dbl(v) > 10 ORDER BY id", "2 14"},
		{"SELECT ROUTINE_NAME, ROUTINE_TYPE, DATA_TYPE FROM information_schema.ROUTINES WHERE ROUTINE_NAME IN ('dbl', 'greet') ORDER BY 1", "dbl FUNCTION int|greet FUNCTION varchar"},
	} {
		if got := query(db, c.sql); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE t SET v = dbl(v) WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if got := query(db, "SELECT v FROM t WHERE id = 1"); got != "10" {
		t.Errorf("UPDATE with a function: %s", got)
	}
	if _, err := db.Query(ctx, "SELECT dbl(1, 2)"); err == nil || !strings.Contains(err.Error(), "Incorrect number of arguments") {
		t.Errorf("wrong argument count: %v", err)
	}
	if _, err := db.Query(ctx, "SELECT loopy(1)"); err == nil {
		t.Error("a function calling itself did not fail")
	}
	if got := query(db, "SHOW CREATE FUNCTION greet"); !strings.Contains(got, "RETURNS varchar(40) CHARSET utf8mb4") {
		t.Errorf("SHOW CREATE FUNCTION: %s", got)
	}
	// A CREATE FUNCTION rolled back with its transaction is gone.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "CREATE FUNCTION tmp() RETURNS INT RETURN 1"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(ctx, "SELECT tmp()"); err == nil {
		t.Error("a rolled-back function is still callable")
	}
	db.Close()

	db, err = Open(dir+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := query(db, "SELECT dbl(4), greet('x')"); got != "8 hi x" {
		t.Errorf("after reopen: %s", got)
	}
	for _, q := range []string{"DROP FUNCTION dbl", "DROP FUNCTION IF EXISTS dbl"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	if _, err := db.Query(ctx, "SELECT dbl(1)"); err == nil {
		t.Error("a dropped function is still callable")
	}
	if _, err := db.Exec(ctx, "DROP FUNCTION dbl"); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("DROP FUNCTION of a missing function: %v", err)
	}
}
