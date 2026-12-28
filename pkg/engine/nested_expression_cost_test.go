package engine

import (
	"strings"
	"testing"
	"time"
)

// Deeply nested or long expressions are typed, parsed and evaluated in
// time linear (or near it) in their size. Each shape below was
// exponential or cubic: a long integer + chain asked integerOperand and
// decimalScaleOf of every subtree at every level, nested derived tables
// were typed twice per level, nested COALESCE measured each argument
// twice per level, and SUBSTRING's keyword-form look-ahead parsed its
// first argument twice per level. Each finished in seconds or never.
func TestNestedExpressionCost(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ne (d DECIMAL(6,2), s VARCHAR(10))", "INSERT INTO ne VALUES (1.50, 'abc')")
	nest := func(wrap, base string, n int) string {
		for i := 0; i < n; i++ {
			base = strings.Replace(wrap, "%", base, 1)
		}
		return base
	}
	cases := []struct{ q, want string }{
		{"SELECT " + strings.Repeat("1+", 2999) + "1", "3000"},
		{"SELECT * FROM " + strings.Repeat("(SELECT * FROM ", 60) + "(SELECT 1 AS x) t0" + strings.Repeat(") x", 60), "1"},
		{"SELECT " + nest("COALESCE(%, 1)", "d", 60) + " FROM ne", "1.5"},
		{"SELECT " + nest("SUBSTRING(%, 1, 2)", "s", 60) + " FROM ne", "ab"},
		{"SELECT " + nest("TRIM(%)", "s", 60) + " FROM ne", "abc"},
		{"SELECT " + nest("SUBSTRING(% FROM 1 FOR 2)", "s", 30) + " FROM ne", "ab"},
	}
	for i, c := range cases {
		start := time.Now()
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("case %d = %s, want %s", i, got, c.want)
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("case %d took %v", i, d)
		}
	}
	// A backtracked look-ahead keeps the placeholders it numbered.
	rows, err := db.Query(ctx, "SELECT SUBSTRING(SUBSTRING(?, ?, 3), 1, ?), TRIM(CONCAT(?, ' '))", "abcdef", 2, 2, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var a, b string
	if !rows.Next() {
		t.Fatal("no row")
	}
	if err := rows.Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a != "bc" || b != "x" {
		t.Errorf("placeholders: %q %q", a, b)
	}
}
