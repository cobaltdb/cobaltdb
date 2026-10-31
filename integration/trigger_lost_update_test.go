package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A counter kept by a trigger (UPDATE summary SET cnt = cnt + 1) lost
// increments under concurrent transactions: the trigger's read-modify-write
// was not part of the transaction's read set, so two transactions read the
// same count and both committed count+1. A conflicting COMMIT now fails
// (the client retries) and the counter matches the rows.
func TestTriggerCounterHasNoLostUpdates(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "tc.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE summary (k INT PRIMARY KEY, cnt INT NOT NULL)")
	mustExec(t, db, ctx, "CREATE TABLE items (id INT AUTO_INCREMENT PRIMARY KEY, k INT NOT NULL)")
	mustExec(t, db, ctx, "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW UPDATE summary SET cnt = cnt + 1 WHERE k = NEW.k")
	mustExec(t, db, ctx, "INSERT INTO summary VALUES (1, 0)")
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 40; n++ {
				for {
					tx, err := db.Begin(ctx)
					if err != nil {
						continue
					}
					if _, err := tx.Exec(ctx, "INSERT INTO items (k) VALUES (1)"); err != nil {
						_ = tx.Rollback()
						continue
					}
					if tx.Commit() == nil {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	got := rowsToStr(t, db, ctx, "SELECT (SELECT cnt FROM summary WHERE k = 1), (SELECT COUNT(*) FROM items)")
	if got != fmt.Sprintf("%d|%d", 240, 240) {
		t.Errorf("summary count | items: %s, want 240|240", got)
	}
}

// ROLLBACK TO SAVEPOINT dropped from the read set every key a rolled-back
// statement wrote, including one an earlier statement had read and written:
// UPDATE c SET n = n + 1; SAVEPOINT s; UPDATE c SET n = n + 1; ROLLBACK TO
// SAVEPOINT s; COMMIT lost concurrent increments. Only reads made after
// the savepoint are dropped now.
func TestRollbackToSavepointKeepsEarlierReads(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "sp.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, n INT)")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (1, 0)")
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 40; n++ {
				for {
					tx, err := db.Begin(ctx)
					if err != nil {
						continue
					}
					ok := true
					for _, s := range []string{"UPDATE c SET n = n + 1 WHERE id = 1", "SAVEPOINT s", "UPDATE c SET n = n + 1 WHERE id = 1", "ROLLBACK TO SAVEPOINT s"} {
						if _, err := tx.Exec(ctx, s); err != nil {
							ok = false
							break
						}
					}
					if !ok {
						_ = tx.Rollback()
						continue
					}
					if tx.Commit() == nil {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	if got := rowsToStr(t, db, ctx, "SELECT n FROM c WHERE id = 1"); got != "240" {
		t.Errorf("counter = %s, want 240", got)
	}
}
