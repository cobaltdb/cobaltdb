package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// `x IN (SELECT v ...)` over an integer result holds the values as an
// int64 set (inValueSet.ints) and builds the keyed index only for other
// lookups: every outer value (integers past 2^53, numeric and non-numeric
// strings, doubles, NULL) is found exactly as the correlated equality
// finds it (<=>, which no semi-join serves through the same value set),
// NOT IN with a NULL in the set is NULL, and a set without
// integers keeps the keyed path.
func TestInSubqueryIntegerSetMatchesEquality(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "i.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE s (id INT PRIMARY KEY, v BIGINT, w BIGINT)")
	exec("CREATE TABLE o (id INT PRIMARY KEY, i BIGINT, t VARCHAR(30), d DOUBLE)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO s VALUES ")
	for k := 0; k < 200; k++ {
		if k > 0 {
			sb.WriteString(",")
		}
		v := fmt.Sprint(k * 5)
		if k == 7 {
			v = "9007199254740993" // 2^53 + 1
		}
		w := v
		if k == 3 {
			w = "NULL"
		}
		fmt.Fprintf(&sb, "(%d, %s, %s)", k, v, w)
	}
	exec(sb.String())
	outer := []struct{ i, t, d string }{
		{"5", "'5'", "5.0"}, {"6", "'6'", "5.5"}, {"0", "'abc'", "0"}, {"9007199254740993", "'9007199254740993'", "9007199254740992"},
		{"9007199254740992", "'9007199254740992'", "1e3"}, {"NULL", "NULL", "NULL"}, {"995", "'995x'", "-0"},
		{"-5", "' 10'", "10.000"}, {"15", "'1.5e1'", "15.0000001"},
	}
	sb.Reset()
	sb.WriteString("INSERT INTO o VALUES ")
	for k, r := range outer {
		if k > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, %s, %s, %s)", k, r.i, r.t, r.d)
	}
	exec(sb.String())
	for _, col := range []string{"i", "t", "d"} {
		for _, set := range []string{"v", "w", "CONCAT('n', v)"} {
			in := materialized(t, db, ctx, fmt.Sprintf("SELECT id, (%s IN (SELECT %s FROM s)) + 0, (%s NOT IN (SELECT %s FROM s)) + 0 FROM o ORDER BY id", col, set, col, set))
			want := materialized(t, db, ctx, fmt.Sprintf(`SELECT id,
				CASE WHEN %[1]s IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM s WHERE %[2]s <=> o.%[1]s) THEN 1 WHEN EXISTS (SELECT 1 FROM s WHERE %[2]s IS NULL) THEN NULL ELSE 0 END,
				CASE WHEN %[1]s IS NULL THEN NULL WHEN EXISTS (SELECT 1 FROM s WHERE %[2]s <=> o.%[1]s) THEN 0 WHEN EXISTS (SELECT 1 FROM s WHERE %[2]s IS NULL) THEN NULL ELSE 1 END
				FROM o ORDER BY id`, col, set))
			if strings.Join(in, ";") != strings.Join(want, ";") {
				t.Errorf("%s IN (SELECT %s ...):\n got %v\nwant %v", col, set, in, want)
			}
		}
	}
}
