package engine

import (
	"strings"
	"testing"
)

// A value refused by a DATE or TIME column is shown in its 1292 message as
// MySQL shows it: control characters and bytes that are no UTF-8 as \xHH
// (the raw bytes went into the message).
func TestTemporalErrorShowsPrintableValue(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE tep (d DATE, t TIME)")
	for _, c := range []struct{ sql, want string }{
		{"INSERT INTO tep (d) VALUES (b'101')", `Incorrect date value: '\x05'`},
		{"INSERT INTO tep (d) VALUES (0x0541FF)", `Incorrect date value: '\x05A\xFF'`},
		{"INSERT INTO tep (t) VALUES (0x05)", `Incorrect time value: '\x05'`},
		{"INSERT INTO tep (d) VALUES ('é')", `Incorrect date value: 'é'`},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(c.want)) {
			t.Errorf("%s: got %v, want %s", c.sql, err, c.want)
		}
	}
}
