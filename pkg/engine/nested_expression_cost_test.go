package engine

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// cteChain is n CTEs each joining the one before to itself.
func cteChain(n int) string {
	parts := []string{"c0 AS (SELECT d FROM ne)"}
	for i := 1; i <= n; i++ {
		parts = append(parts, "c"+strconv.Itoa(i)+" AS (SELECT x.d FROM c"+strconv.Itoa(i-1)+" x JOIN c"+strconv.Itoa(i-1)+" y USING (d))")
	}
	return "WITH " + strings.Join(parts, ", ") + " SELECT * FROM c" + strconv.Itoa(n)
}

// Deeply nested or long expressions are typed, parsed and evaluated in
// time linear (or near it) in their size. Each shape below was
// exponential or cubic: a long integer + chain asked integerOperand and
// decimalScaleOf of every subtree at every level, nested derived tables
// were typed twice per level, nested COALESCE measured each argument
// twice per level, SUBSTRING's keyword-form look-ahead parsed its first
// argument twice per level, uncorrelated nested subqueries were copied per
// resolution and so missed the subquery caches, and a CTE chain's
// collations walked every reference again. Each took seconds or never
// finished.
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
		{"SELECT COUNT(*) FROM ne WHERE d IN " + nest("(SELECT d FROM ne WHERE d IN %)", "(1.5)", 30), "1"},
		{"SELECT COUNT(*) FROM ne n0 WHERE " + nest("EXISTS (SELECT 1 FROM ne WHERE %)", "d = n0.d", 30), "1"},
		{"SELECT " + nest("(SELECT %)", "s", 30) + " FROM ne", "abc"},
		{cteChain(30), "1.5"},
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
	// A chain of views each joining the one before twice: the result's
	// column origins were worked out twice per view (4^depth).
	execAll(t, db, ctx, "CREATE VIEW nv0 AS SELECT d FROM ne")
	for i := 1; i <= 12; i++ {
		execAll(t, db, ctx, "CREATE VIEW nv"+strconv.Itoa(i)+" AS SELECT x.d FROM nv"+strconv.Itoa(i-1)+" x JOIN nv"+strconv.Itoa(i-1)+" y USING (d)")
	}
	start := time.Now()
	rows, err := db.Query(ctx, "SELECT * FROM nv12")
	if err != nil {
		t.Fatal(err)
	}
	rows.ColumnOrigins()
	rows.Close()
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("view chain took %v", d)
	}
	// A backtracked look-ahead keeps the placeholders it numbered.
	rows, err = db.Query(ctx, "SELECT SUBSTRING(SUBSTRING(?, ?, 3), 1, ?), TRIM(CONCAT(?, ' '))", "abcdef", 2, 2, "x")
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
