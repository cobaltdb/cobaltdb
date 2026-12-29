package catalog

import (
	"strings"
	"testing"
)

func TestInteger32BitRangeMySQL84(t *testing.T) {
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE ints (i INTEGER, iu INT UNSIGNED, b BIGINT)")

	// Boundaries fit.
	mustExec(t, c, "INSERT INTO ints VALUES (-2147483648, 0, 9007199254740993)")
	mustExec(t, c, "INSERT INTO ints VALUES (2147483647, 4294967295, -9007199254740993)")

	// Out-of-range writes fail in strict mode (#12).
	for _, q := range []string{
		"INSERT INTO ints (i) VALUES (2147483648)",
		"INSERT INTO ints (i) VALUES (-2147483649)",
		"INSERT INTO ints (iu) VALUES (4294967296)",
		"INSERT INTO ints (iu) VALUES (-1)",
	} {
		if _, err := c.ExecuteQuery(q); err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
			t.Fatalf("%s: expected out of range error, got %v", q, err)
		}
	}
}
