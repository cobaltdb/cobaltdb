package engine

import (
	"context"
	"strings"
	"testing"
)

// TestRangeErrorOperandText: a 1690 names its operands as written, TRUE
// as true (MySQL's conv(true,10,2)), and BIGINT UNSIGNED overflows of
// + - * name the expression, not the values.
func TestRangeErrorOperandText(t *testing.T) {
	db := mustOpenMem(t)
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT (9223372036854775807 - '') DIV BIN(TRUE)":      "BIGINT value is out of range in '((9223372036854775807 - '') DIV conv(true,10,2))'",
		"SELECT CAST(18446744073709551615 AS UNSIGNED) + TRUE": "BIGINT UNSIGNED value is out of range in '(cast(18446744073709551615 as unsigned) + true)'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error %v, want %q", q, err, want)
		}
	}
}
