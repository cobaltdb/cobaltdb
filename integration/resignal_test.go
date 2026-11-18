package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestResignalAndHandlerScope pins RESIGNAL and a top-level SIGNAL (parse
// errors before) and MySQL's handler activation rule: an error raised
// inside a handler's body is not handled by the handlers of the block
// that declared it, only by enclosing blocks'. A handler whose BEGIN ...
// END body failed again ran itself recursively without end (the CALL
// never returned). MySQL 8.4's results.
func TestResignalAndHandlerScope(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY)",
		"INSERT INTO t VALUES (1)",
		"CREATE PROCEDURE r1() BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN SET @x = 'handled'; RESIGNAL; END; INSERT INTO t VALUES (1); END",
		"CREATE PROCEDURE r2() BEGIN DECLARE EXIT HANDLER FOR 1062 RESIGNAL SET MESSAGE_TEXT = 'dup!', MYSQL_ERRNO = 5002; INSERT INTO t VALUES (1); END",
		"CREATE PROCEDURE r3() BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION RESIGNAL SQLSTATE '45001' SET MESSAGE_TEXT = 'wrapped'; INSERT INTO t VALUES (1); END",
		"CREATE PROCEDURE r6() BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET @w = 'outer'; BEGIN DECLARE EXIT HANDLER FOR 1062 RESIGNAL; INSERT INTO t VALUES (1); END; SET @after = 'yes'; END",
		"CREATE PROCEDURE loop1() BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN INSERT INTO t VALUES (1); END; INSERT INTO t VALUES (1); END",
		"CREATE PROCEDURE warn() BEGIN SIGNAL SQLSTATE '01000' SET MESSAGE_TEXT = 'proc warn'; SET @cont = 'continued'; END",
	} {
		mustExec(t, db, ctx, q)
	}
	sig := func(q string) *catalog.SignalError {
		t.Helper()
		_, err := db.Exec(ctx, q)
		var s *catalog.SignalError
		if !errors.As(err, &s) {
			t.Fatalf("%s: err = %v, want a signaled condition", q, err)
		}
		return s
	}
	var dup *catalog.DuplicateKeyError
	if _, err := db.Exec(ctx, "CALL r1()"); !errors.As(err, &dup) {
		t.Errorf("CALL r1(): err = %v, want the duplicate key error raised again", err)
	}
	if s := sig("CALL r2()"); s.Errno != 5002 || s.SQLState != "23000" || s.Message != "dup!" {
		t.Errorf("CALL r2() = %+v", s)
	}
	if s := sig("CALL r3()"); s.Errno != 1644 || s.SQLState != "45001" || s.Message != "wrapped" {
		t.Errorf("CALL r3() = %+v", s)
	}
	mustExec(t, db, ctx, "CALL r6()")
	// The handler's own failure is not handled by itself: it reaches the caller.
	if _, err := db.Exec(ctx, "CALL loop1()"); !errors.As(err, &dup) {
		t.Errorf("CALL loop1(): err = %v, want the duplicate key error", err)
	}
	mustExec(t, db, ctx, "CALL warn()")
	if s := sig("SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'top', MYSQL_ERRNO = 6000"); s.Errno != 6000 || s.Message != "top" {
		t.Errorf("SIGNAL = %+v", s)
	}
	mustExec(t, db, ctx, "SIGNAL SQLSTATE '01000' SET MESSAGE_TEXT = 'just a warning'")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Warning|1642|just a warning" {
		t.Errorf("SHOW WARNINGS = %s", got)
	}
	if _, err := db.Exec(ctx, "RESIGNAL"); err == nil || !strings.Contains(err.Error(), "RESIGNAL when handler not active") {
		t.Errorf("RESIGNAL: err = %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT @x, @w, @after, @cont"); got != "handled|outer|yes|continued" {
		t.Errorf("variables = %s", got)
	}
}
