package engine

import "testing"

// A _binary literal is a binary string (MySQL 8.4): next to another
// literal it compares bytes, even under a case-insensitive connection
// collation, while a case-insensitive column's collation wins over it and
// over a hex literal, LIKE included.
func TestBinaryIntroducerCompares(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"SET NAMES utf8mb4 COLLATE utf8mb4_general_ci",
		"CREATE TABLE bic (t VARCHAR(5) COLLATE utf8mb4_general_ci)",
		"INSERT INTO bic VALUES ('Ab')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT _binary 'Ab' = 'ab', STRCMP('ab', _binary 'Ab'), _binary 'Ab' IN ('ab'), FIELD(_binary 'Ab', 'ab'), 'Ab' LIKE _binary 'ab', 'Ab' LIKE 0x6162"), "false,1,false,0,false,false"; got != want {
		t.Errorf("literals: got %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT t = _binary 'ab', t LIKE _binary 'ab', t LIKE 0x6162, t LIKE BINARY 'ab' FROM bic"), "true,true,true,false"; got != want {
		t.Errorf("column: got %q, want %q", got, want)
	}
}
