package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// TestStartTransactionReadOnlyRefusesWrites pins MySQL's START TRANSACTION
// READ ONLY over SQL: reads work, writes fail (1792 over the protocol,
// txn.ErrReadOnlyTxn here) until the transaction ends (DDL ends it with an
// implicit commit first, as in MySQL), and the next transaction writes
// again. The flag was parsed and ignored.
func TestStartTransactionReadOnlyRefusesWrites(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE tx (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO tx VALUES (1, 10)")
	mustExec(t, db, ctx, "START TRANSACTION READ ONLY")
	if got := rowsToStr(t, db, ctx, "SELECT v FROM tx WHERE id = 1"); got != "10" {
		t.Fatalf("read in read-only transaction = %s", got)
	}
	for _, q := range []string{"UPDATE tx SET v = 0 WHERE id = 1", "INSERT INTO tx VALUES (2, 2)", "DELETE FROM tx"} {
		if _, err := db.Exec(ctx, q); !errors.Is(err, txn.ErrReadOnlyTxn) {
			t.Errorf("%s in READ ONLY transaction: err = %v", q, err)
		}
	}
	mustExec(t, db, ctx, "COMMIT")
	mustExec(t, db, ctx, "START TRANSACTION READ WRITE")
	mustExec(t, db, ctx, "UPDATE tx SET v = v + 1 WHERE id = 1")
	mustExec(t, db, ctx, "COMMIT")
	if got := rowsToStr(t, db, ctx, "SELECT v FROM tx WHERE id = 1"); got != "11" {
		t.Fatalf("v = %s, want 11", got)
	}
}
