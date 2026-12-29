package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// FIELD of a character string and binary literals compares under the
// string's collation, the literals converted to its character set, as
// in MySQL 8.4: FIELD('ABC', 0x616263) and FIELD(s, b) of a binary
// column are 1, while a binary first argument compares bytes,
// FIELD(0x616263, s) 0 under a case-insensitive s.
func TestFieldBinaryLiteralTakesStringCollation(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	session := engine.NewSession()
	session.SetSequentialUpdateSet(true) // a MySQL protocol session
	sess := engine.WithSession(context.Background(), session)
	mustExec(t, db, sess, "CREATE TABLE fb (s VARCHAR(5) COLLATE utf8mb4_0900_ai_ci, b VARBINARY(5))")
	mustExec(t, db, sess, "INSERT INTO fb VALUES ('ABC', 'abc')")
	got := rowsToStr(t, db, sess, "SELECT FIELD(s, 0x616263), FIELD(s, NULL, _binary 'abc'), FIELD(0x616263, s), "+
		"FIELD(s COLLATE utf8mb4_bin, 0x616263), FIELD(s, b), FIELD(b, s) FROM fb")
	if want := "1|2|0|0|1|0"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
