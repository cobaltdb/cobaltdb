package engine

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// MODIFY c ... UNIQUE over repeated values fails with MySQL's 1062 naming
// the key the column's UNIQUE becomes (b_3 next to keys b and b_2).
func TestModifyUniqueDuplicateNamesKey(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE mu (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(10), d INT, KEY (b, c), UNIQUE (a, d), KEY kx (d), KEY (b))",
		"INSERT INTO mu VALUES (1, 0, 0, 'v0', 0), (2, 1, 1, 'v1', 3), (3, 2, 0, 'v2', 6)")
	_, err := db.Exec(ctx, "ALTER TABLE mu MODIFY b INT UNIQUE")
	var dup *catalog.DuplicateKeyError
	if !errors.As(err, &dup) || dup.Key != "b_3" || dup.Value != "0" {
		t.Fatalf("got %v (%#v), want a duplicate of 0 for key b_3", err, dup)
	}
}
