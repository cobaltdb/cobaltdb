package catalog

import (
	"testing"
)

// TestSavepointRollbackClearsManagerWriteSet verifies that ROLLBACK TO SAVEPOINT
// removes the rolled-back row from the writes COMMIT logs and publishes (the
// manager reads them through the transaction state, txn.WriteSource). A row
// left there would be WAL-logged at COMMIT and resurrect on crash recovery.
func TestSavepointRollbackClearsManagerWriteSet(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	if _, err := c.ExecuteQuery("CREATE TABLE sp_t (id INTEGER PRIMARY KEY, val TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	c.BeginTransaction(1)
	// A write before the savepoint must survive.
	if _, err := c.ExecuteQuery("INSERT INTO sp_t VALUES (1, 'keep')"); err != nil {
		t.Fatalf("INSERT keep: %v", err)
	}
	if err := c.Savepoint("s1"); err != nil {
		t.Fatalf("SAVEPOINT: %v", err)
	}
	// A write after the savepoint must be rolled back.
	if _, err := c.ExecuteQuery("INSERT INTO sp_t VALUES (2, 'rollback')"); err != nil {
		t.Fatalf("INSERT rollback: %v", err)
	}

	ts := c.getCurrentTxn()
	if n := ts.WriteCount(); n != 2 {
		t.Fatalf("expected 2 writes before rollback, got %d", n)
	}

	if err := c.RollbackToSavepoint("s1"); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}

	// The post-savepoint write must be gone from COMMIT's writes; the
	// pre-savepoint write must remain (so it is still durably committed).
	var keys []string
	ts.EachWrite(func(_, key string, _ []byte) bool {
		keys = append(keys, key)
		return true
	})
	if len(keys) != 1 || ts.WriteCount() != 1 {
		t.Fatalf("COMMIT would log %d writes (%q) after rollback, want 1 (rolled-back row leaked into WAL path)", len(keys), keys)
	}

	// The rolled-back row must not be visible to the transaction either.
	r, err := c.ExecuteQuery("SELECT id FROM sp_t ORDER BY id")
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	if len(r.Rows) != 1 {
		t.Fatalf("expected 1 visible row after rollback, got %d", len(r.Rows))
	}
}
