package integration

import (
	"fmt"
	"testing"
)

// A string parameter that is an operand of arithmetic is read as MySQL
// 8.4 reads it: an integer when its text is a non-negative BIGINT, so
// `? + 1` with '5' is the integer 6 (PDO and other clients send every
// parameter as a string; it was the DOUBLE 6). Other texts keep their
// meaning ('2.5' + 1 is 3.5), and string contexts keep the string.
func TestStringParameterArithmetic(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct {
		sql  string
		args []interface{}
		want interface{}
	}{
		{"SELECT ? + 1", []interface{}{"5"}, int64(6)},
		{"SELECT 1 + ?", []interface{}{" 7"}, int64(8)},
		{"SELECT ? * 3", []interface{}{"7x"}, int64(21)},
		{"SELECT ? - 1", []interface{}{"abc"}, int64(-1)},
		{"SELECT ? + 1", []interface{}{"-0"}, int64(1)},
		{"SELECT MOD(?, 3)", []interface{}{"10"}, int64(1)},
		{"SELECT ? DIV 2", []interface{}{"7"}, int64(3)},
		{"SELECT ? + 1", []interface{}{"2.5"}, float64(3.5)},
		{"SELECT ? + 1", []interface{}{"-3"}, float64(-2)},
		{"SELECT CONCAT(?, 'x')", []interface{}{"12"}, "12x"},
		// ROUND/TRUNCATE and CAST AS SIGNED read the text as a DECIMAL,
		// ABS/CEIL/FLOOR as a DOUBLE, as MySQL derives the parameter.
		{"SELECT CAST(? AS SIGNED)", []interface{}{"3.7"}, int64(4)},
		{"SELECT CEIL(?)", []interface{}{"2.1"}, float64(3)},
		{"SELECT ROUND(?, 1)", []interface{}{"2.25"}, "2.3"},
		{"SELECT ? + 1.5", []interface{}{"5"}, "6.5"},
	} {
		rows, err := db.Query(ctx, tc.sql, tc.args...)
		if err != nil {
			t.Fatalf("%s %v: %v", tc.sql, tc.args, err)
		}
		var got interface{}
		if !rows.Next() {
			t.Fatalf("%s: no row", tc.sql)
		}
		if err := rows.Scan(&got); err != nil {
			t.Fatal(err)
		}
		_ = rows.Close()
		if fmt.Sprint(got) != fmt.Sprint(tc.want) || (isInt(tc.want) && !isInt(got)) {
			t.Errorf("%s %v = %#v, want %#v", tc.sql, tc.args, got, tc.want)
		}
	}
}

func isInt(v interface{}) bool {
	_, ok := v.(int64)
	return ok
}
