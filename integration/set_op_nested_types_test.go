package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A set operation's column types join every branch's left to right,
// whatever the parentheses: DATE UNION (TIME(2) UNION 'ab') is
// varchar(22), DATE and TIME(2) making DATETIME(2) first; a parenthesized
// set operation's TIME is not widened to a date-time when another branch
// makes the column text; and a column of NULLs only is varbinary(0).
// Values are MySQL 8.4's.
func TestSetOpNestedBranchTypes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	session := engine.NewSession()
	session.SetSequentialUpdateSet(true) // a MySQL protocol session
	sess := engine.WithSession(context.Background(), session)
	mustExec(t, db, sess, "CREATE TABLE n1 (id INT PRIMARY KEY, i INT, dt DATE, ts DATETIME)")
	mustExec(t, db, sess, "CREATE TABLE n2 (id INT PRIMARY KEY, d DECIMAL(4,1), tm TIME(2))")
	mustExec(t, db, sess, "INSERT INTO n1 VALUES (1, 4, '1999-12-31', '2024-01-02 10:00:00')")
	mustExec(t, db, sess, "INSERT INTO n2 VALUES (1, 2.5, '10:00:00.5')")
	for _, c := range []struct{ q, want string }{
		{"SELECT ts AS c0 FROM n1 UNION (SELECT tm FROM n2 UNION SELECT 'ab')", "varchar(22)"},
		{"SELECT dt AS c0 FROM n1 UNION (SELECT tm FROM n2 UNION SELECT 'ab')", "varchar(22)"},
		{"SELECT 'ab' AS c0 UNION (SELECT tm FROM n2 UNION SELECT ts FROM n1)", "varchar(19)"},
		{"SELECT i AS c0 FROM n1 UNION (SELECT d FROM n2 UNION SELECT 'ab')", "varchar(13)"},
		{"SELECT NULL AS c0 FROM n2 INTERSECT ALL SELECT NULL FROM n2", "varbinary(0)"},
		{"SELECT NULL AS c0 FROM n2 UNION SELECT NULL FROM n2", "varbinary(0)"},
	} {
		mustExec(t, db, sess, "DROP TABLE IF EXISTS nx")
		mustExec(t, db, sess, "CREATE TABLE nx AS "+c.q)
		if got := rowsToStr(t, db, sess, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'nx'"); got != c.want {
			t.Errorf("%s: column type %s, want %s", c.q, got, c.want)
		}
	}
	if got, want := rowsToStr(t, db, sess, "SELECT 'ab' AS c0 UNION (SELECT tm FROM n2 UNION SELECT ts FROM n1)"), "ab;10:00:00.50;2024-01-02 10:00:00"; got != want {
		t.Errorf("values %s, want %s", got, want)
	}
}
