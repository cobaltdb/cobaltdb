package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTriggerHandlers pins DECLARE ... HANDLER in trigger bodies (it
// failed every row with "unsupported trigger statement type"): CONTINUE
// goes on, EXIT leaves the block, RESIGNAL raises the handled condition
// again, a handler's own failure is not handled by its own block, and a
// class '01' SIGNAL is a warning. MySQL 8.4's results.
func TestTriggerHandlers(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, q := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, v INT)",
		"CREATE TABLE b (id INT PRIMARY KEY)",
		"CREATE TABLE lg (m VARCHAR(100))",
		"INSERT INTO b VALUES (1)",
		`CREATE TRIGGER ta AFTER INSERT ON a FOR EACH ROW BEGIN
		   DECLARE CONTINUE HANDLER FOR 1062 INSERT INTO lg VALUES (CONCAT('dup for ', NEW.id));
		   INSERT INTO b VALUES (NEW.v);
		   INSERT INTO lg VALUES (CONCAT('after ', NEW.id));
		 END`,
		`CREATE TRIGGER tc BEFORE DELETE ON a FOR EACH ROW BEGIN
		   DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN INSERT INTO lg VALUES ('exit'); RESIGNAL SET MESSAGE_TEXT = 'no delete'; END;
		   INSERT INTO b VALUES (1);
		 END`,
		`CREATE TRIGGER td AFTER UPDATE ON a FOR EACH ROW BEGIN
		   DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN INSERT INTO b VALUES (1); END;
		   SIGNAL SQLSTATE '01000' SET MESSAGE_TEXT = 'just noting';
		   INSERT INTO b VALUES (1);
		 END`,
		"INSERT INTO a VALUES (1, 1), (2, 2)",
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT m FROM lg"); got != "dup for 1;after 1;after 2" {
		t.Errorf("log = %s", got)
	}
	_, err = db.Exec(ctx, "DELETE FROM a WHERE id = 1")
	var sig *catalog.SignalError
	if !errors.As(err, &sig) || sig.Message != "no delete" || sig.Errno != 1062 {
		t.Errorf("DELETE: err = %v, want the resignaled duplicate key as 'no delete'", err)
	}
	// The CONTINUE handler's own failure is not handled by itself.
	var dup *catalog.DuplicateKeyError
	if _, err := db.Exec(ctx, "UPDATE a SET v = 5 WHERE id = 2"); !errors.As(err, &dup) {
		t.Errorf("UPDATE: err = %v, want the duplicate key error", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, v FROM a ORDER BY id"); got != "1|1;2|2" {
		t.Errorf("rows = %s", got)
	}
}
