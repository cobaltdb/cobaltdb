package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestForeignKeyRowReferencingItself pins InnoDB's rule that a row may
// reference itself: INSERT INTO t (id, parent) VALUES (5, 5) failed with
// 1452 because the parent lookup ran before the row existed (UPDATE
// already allowed it). Both the plain and the transaction path are run.
func TestForeignKeyRowReferencingItself(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE node (id INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES node(id) ON DELETE CASCADE)")
	mustExec(t, db, ctx, "INSERT INTO node VALUES (5, 5)")
	mustExec(t, db, ctx, "INSERT INTO node VALUES (6, 5), (7, 7)")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO node VALUES (8, 8)"); err != nil {
		t.Fatalf("self-reference in a transaction: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO node VALUES (9, 10)"); err == nil {
		t.Fatal("missing parent accepted")
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, parent FROM node ORDER BY id"); got != "5|5;6|5;7|7;8|8" {
		t.Errorf("rows = %s", got)
	}
}

// TestForeignKeyMetadataNamesReferencedKey pins two MySQL details of a
// foreign key referencing a UNIQUE column with ON UPDATE RESTRICT:
// REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_NAME names the referenced
// key (it was always PRIMARY), and the 1452/1451 message names the
// declared RESTRICT as SHOW CREATE TABLE does (it was left out).
func TestForeignKeyMetadataNamesReferencedKey(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE par (id INT PRIMARY KEY, code VARCHAR(5) UNIQUE)")
	mustExec(t, db, ctx, "CREATE TABLE ch (id INT PRIMARY KEY, pid INT REFERENCES par(id), pc VARCHAR(5), CONSTRAINT fc FOREIGN KEY (pc) REFERENCES par(code) ON DELETE SET NULL ON UPDATE RESTRICT)")
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME, UNIQUE_CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS ORDER BY 1"); got != "ch_ibfk_1|PRIMARY;fc|code" {
		t.Errorf("REFERENTIAL_CONSTRAINTS = %s", got)
	}
	_, err = db.Exec(ctx, "INSERT INTO ch VALUES (1, NULL, 'zz')")
	var fkErr *catalog.ForeignKeyError
	if !errors.As(err, &fkErr) {
		t.Fatalf("err = %v", err)
	}
	if msg := fkErr.MySQLMessage("d"); !strings.HasSuffix(msg, "REFERENCES `par` (`code`) ON DELETE SET NULL ON UPDATE RESTRICT)") {
		t.Errorf("message = %s", msg)
	}
}
