package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Bit operators work on binary strings that are no hex, bit or NULL
// literals, as MySQL 8.4 does; CHAR() without USING and BINARY x are such
// strings.
func TestBitOperatorsOnBinaryStrings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT HEX(~CHAR(1, 254)), BIT_COUNT(CHAR(255, 1)), HEX(CHAR(1, 128) << 1), HEX(CHAR(1, 128) >> 9), " +
		"HEX(CHAR(255) ^ BINARY 'A'), HEX(CHAR(65) & 'A'), HEX(~0x41), HEX(CHAR(65) << -1), HEX(CHAR(65) << '1'), " +
		"HEX(0x41 & CHAR(3)), HEX(b'1' | CHAR(2)), HEX(0x41 | 0x02), HEX(CHAR(1, 2, 3) << 12), CHARSET(CHAR(65)), CHAR(65) LIKE 'a'"
	want := "FE01,9,0300,0000,BE,0,FFFFFFFFFFFFFFBE,00,82,01,03,43,203000,binary,false"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	if _, err := db.Query(ctx, "SELECT CHAR(1, 2) & CHAR(3)"); !errors.Is(err, query.ErrBitwiseOperandsSize) {
		t.Errorf("operands of different lengths: %v, want 3513", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE bt AS SELECT CHAR(65) AS g, BINARY 'ab' << 1 AS k, "+
		"CHAR(1, 2) | CHAR(3, 4) AS n, 0x41 << 1 AS d"); err != nil {
		t.Fatal(err)
	}
	schema, err := db.TableSchema("bt")
	if err != nil {
		t.Fatal(err)
	}
	for _, col := range []string{"g VARBINARY(4)", "k VARBINARY(8)", "n VARBINARY(8)", "d BIGINT UNSIGNED"} {
		if !strings.Contains(strings.ToUpper(schema), strings.ToUpper(col)) {
			t.Errorf("CTAS column %s missing in %s", col, schema)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT HEX(k), HEX(n), d FROM bt"); got != "C2C4,0306,130" {
		t.Errorf("CTAS values: got %q", got)
	}
}
