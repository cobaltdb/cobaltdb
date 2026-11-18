package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGetDiagnostics pins GET [CURRENT | STACKED] DIAGNOSTICS (a parse
// error before): in a stored program handler it reads the condition that
// activated the handler, the CURRENT area is cleared by the handler's
// first other statement while STACKED keeps it, and outside programs it
// reads the last statement's warnings without clearing them. An
// out-of-range condition number leaves the targets alone. MySQL 8.4's
// results.
func TestGetDiagnostics(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, q := range []string{
		"CREATE TABLE src (id INT PRIMARY KEY, v INT)",
		"INSERT INTO src VALUES (1, 1)",
		"CREATE TABLE log (msg VARCHAR(100))",
		`CREATE PROCEDURE safe_ins() BEGIN
		   DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN
		     GET DIAGNOSTICS CONDITION 1 @err = MESSAGE_TEXT, @no = MYSQL_ERRNO, @st = RETURNED_SQLSTATE;
		     INSERT INTO log VALUES (CONCAT('err ', @no));
		   END;
		   INSERT INTO src VALUES (1, 0);
		 END`,
		`CREATE PROCEDURE sig() BEGIN
		   DECLARE CONTINUE HANDLER FOR SQLSTATE '45000' BEGIN
		     GET STACKED DIAGNOSTICS CONDITION 1 @sm = MESSAGE_TEXT, @ss = RETURNED_SQLSTATE, @se = MYSQL_ERRNO;
		   END;
		   SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'custom', MYSQL_ERRNO = 5001;
		 END`,
		`CREATE PROCEDURE cleared(OUT a VARCHAR(100), OUT b VARCHAR(100)) BEGIN
		   DECLARE EXIT HANDLER FOR 1062 BEGIN
		     DECLARE m VARCHAR(100);
		     GET CURRENT DIAGNOSTICS CONDITION 1 m = MESSAGE_TEXT;
		     SET a = m;
		     GET STACKED DIAGNOSTICS CONDITION 1 m = MESSAGE_TEXT;
		     SET b = m;
		   END;
		   INSERT INTO src VALUES (1, 2);
		 END`,
		"CALL safe_ins()",
		"CALL sig()",
		"CALL cleared(@a, @b)",
	} {
		mustExec(t, db, ctx, q)
	}
	cases := []struct{ q, want string }{
		{"SELECT @err, @no, @st", "Duplicate entry '1' for key 'src.PRIMARY'|1062|23000"},
		{"SELECT msg FROM log", "err 1062"},
		{"SELECT @sm, @ss, @se", "custom|45000|5001"},
		{"SELECT IFNULL(@a, 'none'), @b", "none|Duplicate entry '1' for key 'src.PRIMARY'"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	// Outside programs: the last statement's conditions, left in place.
	mustExec(t, db, ctx, "INSERT IGNORE INTO src VALUES (1, 1), (2, 2)")
	mustExec(t, db, ctx, "GET DIAGNOSTICS @n = NUMBER, @rc = ROW_COUNT")
	mustExec(t, db, ctx, "GET DIAGNOSTICS CONDITION 1 @m = MESSAGE_TEXT, @e = MYSQL_ERRNO, @s = RETURNED_SQLSTATE, @c = CLASS_ORIGIN")
	mustExec(t, db, ctx, "SET @keep = 'x'")
	mustExec(t, db, ctx, "INSERT IGNORE INTO src VALUES (1, 1)")
	mustExec(t, db, ctx, "GET DIAGNOSTICS CONDITION 5 @keep = MESSAGE_TEXT")
	if got := rowsToStr(t, db, ctx, "SELECT @n, @m, @e, @s, @c, @keep"); got != "1|Duplicate entry '1' for key 'src.PRIMARY'|1062|23000|ISO 9075|x" {
		t.Errorf("session diagnostics = %s", got)
	}
}
