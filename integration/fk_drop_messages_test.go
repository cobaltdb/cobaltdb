package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestForeignKeyDropMessagesNameConstraint pins MySQL's messages for drops
// a foreign key prevents. They name the constraint, MySQL's generated
// t_ibfk_N for an unnamed one; the engine printed "<unnamed>". Dropping a
// column is 1828/1829 with MySQL's wording (it was 1105).
func TestForeignKeyDropMessagesNameConstraint(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE p (a INT PRIMARY KEY, b INT UNIQUE)",
		"CREATE TABLE c (x INT, y INT, FOREIGN KEY (x) REFERENCES p (a), FOREIGN KEY (y) REFERENCES p (b))",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"ALTER TABLE c DROP COLUMN x", "Cannot drop column 'x': needed in a foreign key constraint 'c_ibfk_1'"},
		{"ALTER TABLE p DROP COLUMN b", "Cannot drop column 'b': needed in a foreign key constraint 'c_ibfk_2' of table 'c'"},
		{"DROP TABLE p", "c_ibfk_1"},
		{"TRUNCATE TABLE p", "CONSTRAINT `c_ibfk_1`"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
}
