package engine

import (
	"context"
	"strings"
	"testing"
)

// 1690 messages print an expression as MySQL's Item::print does: synonyms
// by their canonical names (POWER is pow, BIN conv(x,10,2), INSTR locate
// with its arguments swapped, MOD and DIV as operators), predicates and
// logical operators in MySQL's forms ((0 <> x) for an operand that is no
// truth value), date arithmetic with interval, and session functions by
// name rather than their substituted values.
func TestErrorExpressionTextNames(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for arg, want := range map[string]string{
		"BIN(1)":                                 "conv(1,10,2)",
		"OCT(1)":                                 "conv(1,10,8)",
		"POWER(2,1)":                             "pow(2,1)",
		"LCASE('a')":                             "lower('a')",
		"MID('ab',1,1)":                          "substr('ab',1,1)",
		"INSTR('abc','b')":                       "locate('b','abc')",
		"1 DIV 1":                                "(1 DIV 1)",
		"MOD(5,2)":                               "(5 % 2)",
		"STDDEV_POP(1)":                          "std(1)",
		"CEIL(1.5)":                              "ceiling(1.5)",
		"DAY('2024-01-01')":                      "dayofmonth('2024-01-01')",
		"1 XOR 0":                                "((0 <> 1) xor (0 <> 0))",
		"1 AND 0":                                "((0 <> 1) and (0 <> 0))",
		"NOT 0":                                  "(0 = 0)",
		"1 IS NOT NULL":                          "(1 is not null)",
		"1 BETWEEN 0 AND 2":                      "(1 between 0 and 2)",
		"1 IN (1,2)":                             "(1 in (1,2))",
		"'a' LIKE 'b'":                           "('a' like 'b')",
		"IFNULL(NULL,1)":                         "ifnull(NULL,1)",
		"ADDDATE('2024-01-01', 1)":               "('2024-01-01' + interval 1 day)",
		"DATE_SUB('2024-01-01', INTERVAL 1 DAY)": "('2024-01-01' - interval 1 day)",
		"DATABASE()":                             "database()",
	} {
		_, err := db.Query(ctx, "SELECT EXP(1000 + 0 * LENGTH("+arg+"))")
		wantText := "'exp((1000 + (0 * length(" + want + "))))'"
		if err == nil || !strings.Contains(err.Error(), wantText) {
			t.Errorf("%s: %v, want %s", arg, err, wantText)
		}
	}
}
