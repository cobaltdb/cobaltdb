package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A duplicate of a case-insensitive UNIQUE value the transaction itself
// wrote names the value being written, as MySQL's 1062 does and as a
// committed holder's does: it named the holder's spelling.
func TestDuplicateOfPendingValueNamesWrittenValue(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		"CREATE TABLE tx (id INT PRIMARY KEY, b VARCHAR(5) COLLATE utf8mb4_0900_ai_ci, UNIQUE KEY ub (b))",
		"INSERT INTO tx VALUES (1, 'q'), (6, 'w')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, first := range []string{
		"INSERT INTO tx VALUES (4, 'p')",
		"UPDATE tx SET b = 'p' WHERE id = 1",
	} {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, first); err != nil {
			t.Fatalf("%s: %v", first, err)
		}
		_, err = tx.Exec(ctx, "UPDATE tx SET b = 'P' WHERE id = 6")
		var dup *catalog.DuplicateKeyError
		if !errors.As(err, &dup) || dup.MySQLMessage() != "Duplicate entry 'P' for key 'tx.ub'" {
			t.Errorf("after %s: %v", first, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}
