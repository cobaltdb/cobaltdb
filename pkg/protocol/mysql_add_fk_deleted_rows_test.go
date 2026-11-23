package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ALTER TABLE ADD FOREIGN KEY checks live rows only: a row deleted before
// it (a tombstone in the tree) made it fail. A real violation is MySQL's
// 1452 worded as MySQL words it.
func TestAddForeignKeyIgnoresDeletedRows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT)",
		"INSERT INTO p VALUES (3)",
		"INSERT INTO c VALUES (10, 3), (13, 99)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	_, err = db.Exec(ctx, "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p(id)")
	if err == nil {
		t.Fatal("ADD FOREIGN KEY over a violating row: no error")
	}
	if code, msg := mysqlErrorText(err, "db"); code != 1452 ||
		msg != "Cannot add or update a child row: a foreign key constraint fails (`db`.`c`, CONSTRAINT `fk` FOREIGN KEY (`pid`) REFERENCES `p` (`id`))" {
		t.Errorf("violation: %d %q", code, msg)
	}
	if _, err := db.Exec(ctx, "DELETE FROM c WHERE id = 13"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p(id)"); err != nil {
		t.Fatalf("ADD FOREIGN KEY after the violating row was deleted: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (14, 98)"); err == nil {
		t.Error("the added foreign key is not enforced")
	}
}
