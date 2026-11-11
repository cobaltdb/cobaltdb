package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestProcedureHandlersMatchMySQLErrorCodes pins stored program handlers
// declared for a MySQL error number or SQLSTATE beyond duplicate keys and
// foreign keys: a CONTINUE handler for 1136 and an EXIT handler for
// SQLSTATE '21S01' catch an INSERT with too many values. Only SIGNAL,
// 1062 and 1452 were recognized, so the error ended the CALL. A CALL run
// through Exec of a procedure with a SELECT drops its result instead of
// failing with "unsupported statement type".
func TestProcedureHandlersMatchMySQLErrorCodes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, s := range []string{
		"CREATE TABLE t1 (id CHAR(16), data INT)",
		`CREATE PROCEDURE hndlr1(val INT)
		BEGIN
		  DECLARE x INT DEFAULT 0;
		  DECLARE foo CONDITION FOR 1136;
		  DECLARE CONTINUE HANDLER FOR foo SET x = 1;
		  INSERT INTO t1 VALUES ('hndlr1', val, 2);
		  IF (x) THEN
		    INSERT INTO t1 VALUES ('hndlr1', val);
		  END IF;
		END`,
		`CREATE PROCEDURE hndlr2(val INT)
		BEGIN
		  DECLARE x INT DEFAULT 0;
		  BEGIN
		    DECLARE EXIT HANDLER FOR SQLSTATE '21S01' SET x = 1;
		    INSERT INTO t1 VALUES ('hndlr2', val, 2);
		  END;
		  INSERT INTO t1 VALUES ('hndlr2', x);
		END`,
		`CREATE PROCEDURE hndlr3()
		BEGIN
		  DECLARE CONTINUE HANDLER FOR 1146 SET @missing = 1;
		  INSERT INTO no_such_table VALUES (1);
		END`,
		"CALL hndlr1(42)",
		"CALL hndlr2(42)",
		"CALL hndlr3()",
		"CREATE PROCEDURE sel1() SELECT 1",
		"CALL sel1()",
	} {
		mustExec(t, db, ctx, s)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, data FROM t1 ORDER BY id"), "hndlr1|42;hndlr2|1"; got != want {
		t.Fatalf("t1 = %s, want %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT @missing"); got != "1" {
		t.Fatalf("@missing = %s, want 1", got)
	}
}
