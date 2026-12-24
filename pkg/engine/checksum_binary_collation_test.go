package engine

import "testing"

// MD5/SHA1/SHA2 give a LOCATE/FIELD/GREATEST argument their binary
// collation, as MySQL 8.4 does: the call compares byte-wise even on a
// case-insensitive column.
func TestChecksumArgumentsCompareBinary(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{"CREATE TABLE ckb (s VARCHAR(10) COLLATE utf8mb4_general_ci)", "INSERT INTO ckb VALUES ('abc')"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	q := "SELECT MD5(LOCATE('B', s)) = MD5(0), SHA1(FIELD(s, 'ABC')) = SHA1(0), MD5(GREATEST(s, 'B')) = MD5('abc'), LOCATE('B', s), MD5(GREATEST(9, 10)) = MD5(10) FROM ckb"
	if got, want := queryRowsText(t, db, ctx, q), "true,true,true,2,true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
