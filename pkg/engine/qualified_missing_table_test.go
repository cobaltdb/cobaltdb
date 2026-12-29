package engine

import (
	"errors"
	"testing"
)

// TestQualifiedMissingTable: a missing table named through a qualifier is
// 1049 for a name that is no database's, else 1146 naming the qualifier,
// as in MySQL.
func TestQualifiedMissingTable(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE DATABASE other", "CREATE TABLE t1 (a INT)")
	for _, c := range []struct {
		q    string
		code uint16
		msg  string
	}{
		{"SELECT * FROM nosuch.t", 1049, "Unknown database 'nosuch'"},
		{"INSERT INTO nosuch.t VALUES (1)", 1049, "Unknown database 'nosuch'"},
		{"DELETE FROM x.t", 1049, "Unknown database 'x'"},
		{"SELECT * FROM (SELECT * FROM q.t) d", 1049, "Unknown database 'q'"},
		{"SELECT * FROM sys.version", 1146, "Table 'sys.version' doesn't exist"},
		{"SELECT * FROM other.nosuch", 1146, "Table 'other.nosuch' doesn't exist"},
		{"SELECT nosuch.f(1)", 1305, "FUNCTION nosuch.f does not exist"},
		{"CALL nosuch.p()", 1305, "PROCEDURE nosuch.p does not exist"},
	} {
		_, err := db.Query(ctx, c.q)
		if errors.Is(err, errNotAQuery) {
			_, err = db.Exec(ctx, c.q)
		}
		var coded *CodedError
		if !errors.As(err, &coded) || coded.Code != c.code || coded.Msg != c.msg {
			t.Errorf("%s: %v, want %d %s", c.q, err, c.code, c.msg)
		}
	}
	// A qualified table that exists is read; an unqualified missing one
	// keeps the engine's error.
	if got := queryRowsText(t, db, ctx, "SELECT COUNT(*) FROM nosuch.t1"); got != "0" {
		t.Errorf("nosuch.t1: %s", got)
	}
	var coded *CodedError
	if _, err := db.Query(ctx, "SELECT a.x FROM nosuch AS a"); err == nil || errors.As(err, &coded) {
		t.Errorf("unqualified: %v", err)
	}
}
