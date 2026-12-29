package engine

import (
	"strings"
	"testing"
)

// BIT_AND/BIT_OR/BIT_XOR of a binary string argument work byte by byte,
// as in MySQL 8.4: grouped, ungrouped, over no rows (a string of the
// argument's length) and as windows; values of different lengths are
// 3513 and arguments longer than 511 bytes 3514.
func TestBitAggregatesOfBinaryStrings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE bb (id INT PRIMARY KEY, g INT, b VARBINARY(4), f BINARY(2), bl BLOB, s VARCHAR(10))",
		"INSERT INTO bb VALUES (1, 1, 'ab', 'ab', 'x', '12'), (2, 1, 'cd', 'cd', 'y', '7'), (3, 2, 'xyz', 'xy', 'z', '3')")
	for _, c := range []struct{ q, want string }{
		{"SELECT HEX(BIT_AND(b)), HEX(BIT_OR(b)), HEX(BIT_XOR(b)) FROM bb WHERE g = 1", "6160,6366,0206"},
		{"SELECT g, HEX(BIT_OR(f)) FROM bb GROUP BY g ORDER BY g", "1,6366 2,7879"},
		{"SELECT HEX(BIT_AND(f)), HEX(BIT_OR(f)), HEX(BIT_XOR(f)) FROM bb WHERE id = 0", "FFFF,0000,0000"},
		{"SELECT id, HEX(BIT_XOR(f) OVER (ORDER BY id)) FROM bb", "1,6162 2,0206 3,7A7F"},
		{"SELECT HEX(BIT_AND(CAST(s AS BINARY(4)))) FROM bb WHERE id = 0", "FFFFFFFF"},
		{"SELECT BIT_OR(s) FROM bb", "15"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT BIT_OR(b) FROM bb", "must be of equal length"},
		{"SELECT BIT_AND(bl) FROM bb", "longer than 511 bytes"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want %q", c.q, err, c.want)
		}
	}
}
