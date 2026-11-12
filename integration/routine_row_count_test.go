package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRoutineSessionFunctions pins MySQL 8.4's results: inside a stored
// procedure, ROW_COUNT() and LAST_INSERT_ID() read the body's own
// statements (ROW_COUNT() after an UPDATE of two rows is 2). The body is
// parsed at CREATE, so the session values substituted into top-level
// statements never reached it: ROW_COUNT() was -1 and LAST_INSERT_ID() 0.
func TestRoutineSessionFunctions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE inv (id INT PRIMARY KEY AUTO_INCREMENT, qty INT)")
	mustExec(t, db, ctx, "INSERT INTO inv (qty) VALUES (1), (2), (10)")
	mustExec(t, db, ctx, `CREATE PROCEDURE p1(OUT n INT, OUT m INT, OUT k INT) BEGIN
		UPDATE inv SET qty = qty + 1 WHERE qty < 5; SET n = ROW_COUNT();
		INSERT INTO inv (qty) VALUES (7); SET m = LAST_INSERT_ID(); SET k = ROW_COUNT(); END`)
	mustExec(t, db, ctx, "CALL p1(@n, @m, @k)")
	if got := rowsToStr(t, db, ctx, "SELECT @n, @m, @k"); got != "2|4|1" {
		t.Fatalf("@n, @m, @k = %s, want 2|4|1", got)
	}
}
