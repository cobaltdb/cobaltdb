package engine

import (
	"strings"
	"testing"
)

// TestIntegerTextArgumentWarnings: CHAR codes, CONV bases and INTERVAL
// amounts read from text warn 1292 as MySQL's val_int does (a SECOND
// amount as a DECIMAL), and CAST of a DECIMAL past BIGINT warns too.
func TestIntegerTextArgumentWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, value, warning string }{
		{"SELECT CHAR('65x')", "A", "Truncated incorrect INTEGER value: '65x'"},
		{"SELECT CONV('1', 'x', 10)", "<nil>", "Truncated incorrect INTEGER value: 'x'"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL '2x' DAY)", "2024-01-03", "Truncated incorrect INTEGER value: '2x'"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL '1.5x' SECOND)", "2024-01-01 00:00:01.500000", "Truncated incorrect DECIMAL value: '1.5x'"},
		{"SELECT CAST(99999999999999999999 AS UNSIGNED)", "18446744073709551615", "Truncated incorrect DECIMAL value: '99999999999999999999'"},
		{"SELECT CAST(-99999999999999999999 AS SIGNED)", "-9223372036854775808", "Truncated incorrect DECIMAL value: '-99999999999999999999'"},
		{"SELECT CAST(-1.5 AS UNSIGNED)", "18446744073709551614", ""},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.value {
			t.Errorf("%s = %s, want %s", c.q, got, c.value)
		}
		// The code comes from the protocol's mapping (1292 on the wire).
		want := "<nil>"
		if c.warning != "" {
			want = c.warning
		}
		got := "<nil>"
		if text := queryRowsText(t, db, ctx, "SHOW WARNINGS"); text != "" {
			if parts := strings.SplitN(text, ",", 3); len(parts) == 3 {
				got = parts[2]
			}
		}
		if got != want {
			t.Errorf("%s: warnings %q, want %q", c.q, got, want)
		}
	}
}
