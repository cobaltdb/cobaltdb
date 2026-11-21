package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestProcedureExitHandlerFromNestedBody pins MySQL 8.4: an EXIT handler
// leaves the block that declared it even when the condition is raised
// inside an IF or a loop body of that block. The procedure went on with
// the statement after the IF, so a guarded transfer (SIGNAL when the
// balance is too low, handler ROLLBACK) still moved the money. Routine
// names are case-insensitive, and a wrong argument count is 1318's text.
func TestProcedureExitHandlerFromNestedBody(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE acc (id INT PRIMARY KEY, bal INT)")
	mustExec(t, db, ctx, "CREATE TABLE outcome (name VARCHAR(10), v INT)")
	mustExec(t, db, ctx, "INSERT INTO acc VALUES (1, 100), (3, 0)")
	mustExec(t, db, ctx, `CREATE PROCEDURE xfer(a INT, b INT, amt INT)
BEGIN
  DECLARE cur INT;
  DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN ROLLBACK; INSERT INTO outcome VALUES ('xfer', 0); END;
  START TRANSACTION;
  SELECT bal INTO cur FROM acc WHERE id = a;
  IF cur < amt THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'insufficient'; END IF;
  UPDATE acc SET bal = bal - amt WHERE id = a;
  UPDATE acc SET bal = bal + amt WHERE id = b;
  COMMIT;
  INSERT INTO outcome VALUES ('xfer', 1);
END`)
	mustExec(t, db, ctx, `CREATE PROCEDURE looped()
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE EXIT HANDLER FOR SQLSTATE '45000' INSERT INTO outcome VALUES ('loop', i);
  WHILE i < 5 DO
    SET i = i + 1;
    IF i = 2 THEN SIGNAL SQLSTATE '45000'; END IF;
  END WHILE;
  INSERT INTO outcome VALUES ('loop', 99);
END`)
	mustExec(t, db, ctx, "CALL xfer(3, 1, 10)")
	mustExec(t, db, ctx, "CALL XFER(1, 3, 30)")
	mustExec(t, db, ctx, "CALL Looped()")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, bal FROM acc ORDER BY id"), "1|70;3|30"; got != want {
		t.Errorf("balances = %q, want %q", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT name, v FROM outcome"), "xfer|0;xfer|1;loop|2"; got != want {
		t.Errorf("outcomes = %q, want %q", got, want)
	}
	_, err = db.Exec(ctx, "CALL Xfer(1)")
	if err == nil || !strings.Contains(err.Error(), "Incorrect number of arguments for PROCEDURE Xfer; expected 3, got 1") {
		t.Errorf("CALL Xfer(1): %v", err)
	}
}
