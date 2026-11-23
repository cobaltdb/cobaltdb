package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Writing through a view that cannot take the write gives MySQL 8.4's
// codes: INSERT is 1471 "not insertable-into" (it was 1288), DELETE from a
// join view 1395, UPDATE 1288.
func TestMySQLViewWriteErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE bt (a INT, b INT)",
		"CREATE VIEW vg AS SELECT b, COUNT(*) c FROM bt GROUP BY b",
		"CREATE VIEW vd AS SELECT DISTINCT a FROM bt",
		"CREATE VIEW vj AS SELECT x.a, y.b FROM bt x JOIN bt y ON x.a = y.a",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, c := range []struct {
		q    string
		code uint16
		msg  string
	}{
		{"INSERT INTO vg VALUES (1, 2)", 1471, "The target table vg of the INSERT is not insertable-into"},
		{"INSERT INTO vd VALUES (1)", 1471, "The target table vd of the INSERT is not insertable-into"},
		{"UPDATE vg SET b = 1", 1288, "The target table vg of the UPDATE is not updatable"},
		{"DELETE FROM vj", 1395, "Can not delete from join view 'db.vj'"},
	} {
		_, err := db.Exec(ctx, c.q)
		if err == nil {
			t.Errorf("%s: no error", c.q)
			continue
		}
		if code, msg := mysqlErrorText(err, "db"); code != c.code || msg != c.msg {
			t.Errorf("%s: %d %q, want %d %q", c.q, code, msg, c.code, c.msg)
		}
	}
}
