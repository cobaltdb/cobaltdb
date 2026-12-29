package engine

import (
	"strings"
	"testing"
)

// Binary strings made of literals are typed as MySQL 8.4 types them:
// _binary 'Ab' and UPPER(X'E282') are VARBINARY (a hex literal has its
// bytes' length; it was a LONGBLOB), SOUNDEX of a binary string is
// binary, and FROM_BASE64 of a number or of INET6_ATON is sized from it.
func TestBinaryLiteralResultTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, "SELECT _binary 'Ab', UPPER(X'E282'), TRIM(X'E282'), SOUNDEX(0x61FF62), "+
		"FROM_BASE64(ASCII('A')), FROM_BASE64(INET6_ATON('::1'))")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "VARBINARY(2)|VARBINARY(2)|VARBINARY(2)|VARBINARY(4)|VARBINARY(2)|VARBINARY(12)"; hints != want {
		t.Errorf("hints\n got  %s\n want %s", hints, want)
	}
}
