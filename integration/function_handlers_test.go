package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestStoredFunctionHandlers pins handlers in stored function bodies
// (they failed with "not supported in a stored function"): a NOT FOUND
// handler catches SELECT ... INTO of no rows, an EXIT handler can RETURN,
// and without a handler no rows leave the variable as it was. MySQL
// 8.4's results.
func TestStoredFunctionHandlers(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10)",
		`CREATE FUNCTION getv(k INT) RETURNS INT READS SQL DATA BEGIN
		   DECLARE r INT DEFAULT -1;
		   DECLARE CONTINUE HANDLER FOR NOT FOUND SET r = -2;
		   SELECT v INTO r FROM t WHERE id = k;
		   RETURN r;
		 END`,
		`CREATE FUNCTION safe_div(a INT, b INT) RETURNS INT DETERMINISTIC BEGIN
		   DECLARE EXIT HANDLER FOR SQLEXCEPTION RETURN NULL;
		   IF b = 0 THEN SIGNAL SQLSTATE '22012' SET MESSAGE_TEXT = 'div zero'; END IF;
		   RETURN a DIV b;
		 END`,
		`CREATE FUNCTION nf(k INT) RETURNS INT READS SQL DATA BEGIN
		   DECLARE r INT DEFAULT 7;
		   SELECT v INTO r FROM t WHERE id = k;
		   RETURN r;
		 END`,
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT getv(1), getv(2), safe_div(7, 2), IFNULL(safe_div(1, 0), 'null'), nf(5)"); got != "10|-2|3|null|7" {
		t.Errorf("results = %s", got)
	}
}
