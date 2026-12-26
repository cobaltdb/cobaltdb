package engine

import (
	"strings"
	"testing"
)

// String results are sized as MySQL 8.4 sizes them: counts that are
// constant calls are read (SPACE(HEX(1)) is VARCHAR(1), SPACE(NULL)
// VARCHAR(0)), SUBSTR/MID follow MySQL's start rules over binary
// functions' bytes, binary CONCAT/IFNULL/GREATEST count a character
// argument's characters at four bytes, and GREATEST/LEAST of strings are
// strings. Each was a LONGTEXT/LONGBLOB or a too short VARBINARY.
func TestConstantStringLengths(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT SPACE(HEX(1)), SPACE(NULL), SPACE(UNHEX('%')), CONVERT(SPACE(NULL) USING utf8mb4), REPEAT('a', -1)",
			"VARCHAR(1),VARCHAR(0),VARCHAR(0),VARCHAR(0),LONGTEXT"},
		{"SELECT MID(INET6_ATON('1.2.3.4'), 1, 2), MID(INET6_ATON('12'), 0, 0), SUBSTR(UNHEX('4142'), 2), LEFT(INET6_ATON('::1'), 2)",
			"VARBINARY(2),VARBINARY(0),VARBINARY(7),VARBINARY(2)"},
		{"SELECT CONCAT('ab', 0x41), IFNULL('ab', 0x41), CONCAT_WS(',', 'ab', 0x41), GREATEST('ab', 'c'), LEAST('naïve', 0x61FF62)",
			"VARBINARY(9),VARBINARY(8),VARBINARY(13),VARCHAR(2),VARBINARY(20)"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		got := strings.Join(rows.ColumnTypeHints(), ",")
		_ = rows.Close()
		if got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
