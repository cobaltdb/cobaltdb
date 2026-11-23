package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A multi-table UPDATE with ORDER BY or LIMIT is MySQL's 1221 "Incorrect
// usage of UPDATE and ORDER BY" (it was a 1064 syntax error at the
// clause); a single-table UPDATE keeps both.
func TestMultiTableUpdateOrderLimit(t *testing.T) {
	for sql, want := range map[string]string{
		"UPDATE a JOIN b ON b.x = a.id SET a.v = 1 LIMIT 1": "Incorrect usage of UPDATE and LIMIT",
		"UPDATE a, b SET a.v = 1 ORDER BY a.id":             "Incorrect usage of UPDATE and ORDER BY",
	} {
		_, err := query.Parse(sql)
		if err == nil {
			t.Fatalf("%s parsed", sql)
		}
		if code, msg := mysqlErrorText(err, "db"); code != 1221 || msg != want {
			t.Errorf("%s: %d %q, want 1221 %q", sql, code, msg, want)
		}
	}
	if _, err := query.Parse("UPDATE a SET v = 1 ORDER BY id LIMIT 1"); err != nil {
		t.Errorf("single-table UPDATE ... ORDER BY ... LIMIT: %v", err)
	}
}
