package integration

import "testing"

// MOD and % of an integer past 2^53 and a DECIMAL are exact, as in MySQL
// 8.4 (9223372036854775807 % 2.5 is 2.0; through float64 it was 0.5), and
// MOD keeps its operands' larger scale in string contexts. TRUE/FALSE and
// predicate results are integers in arithmetic: -1 * FALSE is BIGINT 0,
// not the DOUBLE -0.
func TestModuloExactAndBooleanArithmetic(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT MOD(9223372036854775807, 2.5), 9223372036854775807 % 2.5", "2.0|2.0"},
		{"SELECT MOD(-9223372036854775807, 2.5), MOD(123456789012345678, 0.7)", "-2.0|0.3"},
		{"SELECT CONCAT(MOD(7, 1.00)), CONCAT(7 % 1.00)", "0.00|0.00"},
		{"SELECT CONCAT(-1 * FALSE), CONCAT((1 < 0) * -1), CONCAT(TRUE * -1)", "0|0|-1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	rows, err := db.Query(ctx, "SELECT 1 + TRUE, -1 * FALSE, (1 > 0) * -1, TRUE % 2")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		t.Fatal("no row")
	}
	vals := make([]interface{}, 4)
	ptrs := make([]interface{}, 4)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{2, 0, -1, 1} {
		if got, ok := vals[i].(int64); !ok || got != want {
			t.Errorf("column %d = %#v, want int64 %d", i, vals[i], want)
		}
	}
}
