package engine

import (
	"strings"
	"testing"
)

// Bit operators, BIT_COUNT and HEX read numbers past BIGINT as MySQL
// 8.4's val_int: literals and DECIMALs clamp, computed DOUBLEs are 1690.
func TestBitOperandsPastBigint(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT 1e19 | 0, ~1e19, BIT_COUNT(1e19), (18446744073709551615 - 1.5) | 0, 18446744073709551615 | 0, HEX(2.5e0), HEX(1e19)"
	if got, want := queryRowsText(t, db, ctx, q), "9223372036854775807,9223372036854775808,63,9223372036854775807,18446744073709551615,2,7FFFFFFFFFFFFFFF"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, q := range []string{"SELECT (1e19 + 0) >> 1", "SELECT -1e19 | 0", "SELECT POW(2, 64) & 1", "SELECT BIT_COUNT('1e19' + 0)", "SELECT HEX(1e19 + 0)"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "BIGINT value is out of range") {
			t.Errorf("%s: got %v, want 1690", q, err)
		}
	}
}
