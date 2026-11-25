package integration

import (
	"strings"
	"testing"
)

// A division with a text operand is DOUBLE, as in MySQL 8.4:
// ' 5 ' / -9223372036854775808 is -5.421010862427522e-19 (the exact DECIMAL
// quotient at scale 4 was 0). DIV of a BIGINT past 2^53 and a DECIMAL is
// exact (9223372036854775807 DIV 3.14159 is 2935892983124715767; through a
// float64 it was ...716032), and a quotient past BIGINT without an
// UNSIGNED operand is 1690. LIKE, BETWEEN and other predicates are
// integers next to a DECIMAL ((x LIKE y) % 1.0000 is 0.0000, it was 0).
func TestDivisionTextAndExactDiv(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT ' 5 ' / -9223372036854775808, ' 5 ' / 2", "-5.421010862427522e-19|2.5"},
		{"SELECT 9223372036854775807 DIV 3.14159, -9223372036854775807 DIV 2.5, 9007199254740993 DIV 1.5", "2935892983124715767|-3689348814741910322|6004799503160662"},
		{"SELECT 18446744073709551615 DIV 1.5", "12297829382473034410"},
		// Predicates are integers next to a DECIMAL: the larger scale shows.
		{"SELECT REPEAT((3.14159 LIKE -0.75) % 1.0000, 2), CONCAT((2 BETWEEN 1 AND 3) * 1.50)", "0.00000.0000|1.50"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	for _, sql := range []string{"SELECT 9223372036854775807 DIV 0.7", "SELECT CAST(18446744073709551615 AS DECIMAL(30)) DIV 1"} {
		if got := rowsToStr(t, db, ctx, sql); !strings.Contains(got, "BIGINT value is out of range") {
			t.Errorf("%s = %q, want 1690", sql, got)
		}
	}
}
