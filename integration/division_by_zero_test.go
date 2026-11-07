package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL divides by zero to NULL in queries (/, %, MOD, DIV) and fails a
// data change that divides by zero (strict mode with
// ERROR_FOR_DIVISION_BY_ZERO, error 1365) unless it is INSERT IGNORE.
// CobaltDB raised an error in every context, so a report query over a
// column holding zeros failed instead of returning NULLs.
func TestDivisionByZeroFollowsMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE dz (id INT PRIMARY KEY, a INT, b DOUBLE)",
		"INSERT INTO dz VALUES (1, 10, 0), (2, 20, 4)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}

	rows, err := db.Query(ctx, "SELECT a / b, a % b, MOD(a, b), a DIV b FROM dz ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var got []string
	for rows.Next() {
		var w, x, y, z interface{}
		if err := rows.Scan(&w, &x, &y, &z); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(w, " ", x, " ", y, " ", z))
	}
	rows.Close()
	if want := "<nil> <nil> <nil> <nil>|5 0 0 5"; strings.Join(got, "|") != want {
		t.Errorf("divisions = %q, want %q", strings.Join(got, "|"), want)
	}

	for _, q := range []string{"SELECT 1/0", "SELECT 0/0", "SELECT 5 DIV 0", "SELECT 5 % 0"} {
		var v interface{}
		if err := db.QueryRow(ctx, q).Scan(&v); err != nil || v != nil {
			t.Errorf("%s = %v, %v; want NULL", q, v, err)
		}
	}
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM dz WHERE a / b > 1").Scan(&n); err != nil || n != 1 {
		t.Errorf("WHERE a / b > 1: %d, %v; want 1", n, err)
	}

	for _, s := range []string{
		"UPDATE dz SET a = a / b WHERE id = 1",
		"UPDATE dz SET a = 5 WHERE a / b > 100",
		"DELETE FROM dz WHERE a / b > 100",
		"INSERT INTO dz VALUES (3, 1/0, 0)",
		"INSERT INTO dz SELECT 4, 1/0, 0",
	} {
		if _, err := db.Exec(ctx, s); err == nil || !strings.Contains(err.Error(), "division by zero") {
			t.Errorf("%s: %v, want division by zero", s, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT IGNORE INTO dz VALUES (5, 1/0, 0)"); err != nil {
		t.Fatalf("INSERT IGNORE: %v", err)
	}
	var a interface{}
	if err := db.QueryRow(ctx, "SELECT a FROM dz WHERE id = 5").Scan(&a); err != nil || a != nil {
		t.Errorf("INSERT IGNORE stored %v, %v; want NULL", a, err)
	}
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM dz").Scan(&n); err != nil || n != 3 {
		t.Errorf("rows = %d, %v; want 3", n, err)
	}
}
