package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A regexp function's constant pattern, replacement and match type are
// read before its subject, as MySQL 8.4 reads them when it resolves the
// call: a NULL one makes the call NULL without the subject's error
// (LPAD('naïve', 9, X'E282') alone fails with 3854).
func TestRegexpConstantArgumentsReadFirst(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	session := engine.NewSession()
	session.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := engine.WithSession(context.Background(), session)
	got := rowsToStr(t, db, ctx, "SELECT REGEXP_LIKE(LPAD('naïve', 9, X'E282'), NULL), LPAD('naïve', 9, X'E282') REGEXP NULL, "+
		"REGEXP_REPLACE(LPAD('naïve', 9, X'E282'), 'a', NULL), REGEXP_LIKE(LPAD('naïve', 9, X'E282'), 'a', NULL), REGEXP_INSTR(LPAD('naïve', 9, X'E282'), NULL)")
	if want := "NULL|NULL|NULL|NULL|NULL"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
