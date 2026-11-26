package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A CHAR/VARCHAR/TEXT/ENUM column among the arguments of COALESCE/IFNULL
// (or the branches of IF/CASE) makes the result a string, as in MySQL
// 8.4: COALESCE(i, s) of 5 is '5' and IFNULL(d, s) of a DECIMAL(6,2) 2.5
// is '2.50'. They were numbers whenever every row took the number
// branch.
func TestTextColumnBranchesMakeStrings(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE tb (id INT PRIMARY KEY, i INT, s VARCHAR(20), b TINYINT(1), d DECIMAL(6,2), e ENUM('x','y'))",
		"INSERT INTO tb VALUES (1, 5, 'abc', 1, 2.50, 'x'), (2, -2, '10', 0, -1.25, NULL)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT COALESCE(i, s) FROM tb ORDER BY id", "5;-2"},
		{"SELECT IFNULL(d, s) FROM tb ORDER BY id", "2.50;-1.25"},
		{"SELECT HEX(COALESCE(i, s)) FROM tb ORDER BY id", "35;2D32"},
		{"SELECT COALESCE(e, i) FROM tb ORDER BY id", "x;-2"},
		{"SELECT CASE WHEN b IS NOT NULL THEN d ELSE s END FROM tb ORDER BY id", "2.50;-1.25"},
		{"SELECT COALESCE(i, s) + 1 FROM tb ORDER BY id", "6;-1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	rows, err := db.Query(ctx, "SELECT COALESCE(i, s) FROM tb WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		if _, ok := v.(string); !ok {
			t.Errorf("COALESCE(i, s) is %T, want a string", v)
		}
	}
}

// An INTERVAL amount that is a DOUBLE (an exponent literal, a DOUBLE
// function, a parameter bound to a float64) rounds half to even, as
// MySQL's val_int does: INTERVAL 2.5e0 DAY is 2 days, while the DECIMAL
// 2.5 is 3.
func TestDoubleIntervalAmountRoundsHalfEven(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if got, want := rowsToStr(t, db, ctx, "SELECT DATE_ADD('2024-01-01', INTERVAL 2.5e0 DAY), "+
		"DATE_ADD('2024-01-01', INTERVAL -2.5e0 DAY), DATE_ADD('2024-01-01', INTERVAL 3.5e0 DAY), "+
		"DATE_ADD('2024-01-01', INTERVAL SQRT(6.25) DAY), DATE_ADD('2024-01-01', INTERVAL 2.5 DAY), "+
		"DATE_ADD('2024-01-01', INTERVAL 2.5e0 HOUR)"),
		"2024-01-03|2023-12-30|2024-01-05|2024-01-03|2024-01-04|2024-01-01 02:00:00"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT DATE_ADD('2024-01-01', INTERVAL ? DAY)", 2.5)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		if s, _ := v.(string); s != "2024-01-03" {
			t.Errorf("INTERVAL ? DAY of float64 2.5 = %v, want 2024-01-03", v)
		}
	}
}
