package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGeneratedKindAndMissingParentTable pins MySQL 8.4's results:
// information_schema.COLUMNS.EXTRA reports a VIRTUAL generated column as
// VIRTUAL GENERATED (it read STORED GENERATED), and a child row whose
// parent table was dropped with FOREIGN_KEY_CHECKS=0 fails with MySQL's
// 1452 for the constraint (the error was a bare "referenced table not
// found").
func TestGeneratedKindAndMissingParentTable(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY, q INT, v INT AS (q * 2) VIRTUAL, s INT AS (q * 3) STORED)")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS WHERE TABLE_NAME = 'g' AND EXTRA <> '' ORDER BY ORDINAL_POSITION"); got != "v|VIRTUAL GENERATED;s|STORED GENERATED" {
		t.Fatalf("EXTRA = %s", got)
	}
	// CREATE TABLE LIKE keeps the kind (the copy's v was STORED).
	mustExec(t, db, ctx, "CREATE TABLE g2 LIKE g")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS WHERE TABLE_NAME = 'g2' AND EXTRA <> '' ORDER BY ORDINAL_POSITION"); got != "v|VIRTUAL GENERATED;s|STORED GENERATED" {
		t.Fatalf("LIKE copy EXTRA = %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE p (a INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, pa INT, CONSTRAINT fk_c FOREIGN KEY (pa) REFERENCES p (a))")
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 0")
	mustExec(t, db, ctx, "DROP TABLE p")
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 1")
	_, err := db.Exec(ctx, "INSERT INTO c VALUES (1, 7)")
	var fkErr *catalog.ForeignKeyError
	if !errors.As(err, &fkErr) || !strings.Contains(fkErr.MySQLMessage("db"), "CONSTRAINT `fk_c` FOREIGN KEY (`pa`) REFERENCES `p` (`a`)") {
		t.Fatalf("err = %v", err)
	}
}
