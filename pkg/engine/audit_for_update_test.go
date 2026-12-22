package engine

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestAuditSelectForUpdatePreventsLostUpdate verifies that SELECT ... FOR UPDATE
// prevents lost updates in the read-modify-write pattern: the row read under
// FOR UPDATE is locked, so a concurrent autocommit write of it (on this
// WAL-less database too) waits for the transaction to end and then applies
// to its committed row, as in InnoDB, instead of being overwritten by the
// transaction's stale value. Without it, `SELECT v; UPDATE SET v=<computed>`
// loses updates under the engine's Read Committed isolation.
func TestAuditSelectForUpdatePreventsLostUpdate(t *testing.T) {
	ctx := context.Background()
	db := mustOpenMem(t)
	defer db.Close()
	mustExec(t, db, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, db, "INSERT INTO a VALUES (1, 100)")

	// T1 reads under FOR UPDATE, a concurrent writer tries to change the
	// row, then T1 writes its computed value and commits.
	done := make(chan error, 1)
	barrier := make(chan struct{})
	proceed := make(chan struct{})
	go func() {
		_, _ = db.Exec(ctx, "BEGIN")
		rows, _ := db.Query(ctx, "SELECT v FROM a WHERE id = 1 FOR UPDATE")
		var v int64
		if rows.Next() {
			_ = rows.Scan(&v)
		}
		rows.Close()
		close(barrier) // FOR UPDATE read done
		<-proceed      // the concurrent writer is waiting
		_, _ = db.Exec(ctx, fmt.Sprintf("UPDATE a SET v = %d WHERE id = 1", v+1))
		_, cerr := db.Exec(ctx, "COMMIT")
		if cerr != nil {
			_, _ = db.Exec(ctx, "ROLLBACK")
		}
		done <- cerr
	}()

	<-barrier
	// Concurrent modification (autocommit on another goroutine).
	written := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "UPDATE a SET v = v + 100 WHERE id = 1")
		written <- err
	}()
	select {
	case err := <-written:
		t.Fatalf("the concurrent write did not wait for the FOR UPDATE lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(proceed)

	if err := <-done; err != nil {
		t.Fatalf("COMMIT of the FOR UPDATE transaction: %v", err)
	}
	if err := <-written; err != nil {
		t.Fatalf("concurrent write: %v", err)
	}
	// Both changes survive: 100 + 1 by T1, then + 100 by the writer.
	rows, err := db.Query(ctx, "SELECT v FROM a WHERE id = 1")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var final int64
	if rows.Next() {
		_ = rows.Scan(&final)
	}
	if final != 201 {
		t.Fatalf("final v = %d, want 201 (an update was lost)", final)
	}
}

// TestAuditForUpdateBankTransferConserves runs concurrent read-modify-write
// transfers using SELECT ... FOR UPDATE and asserts the total balance is
// conserved (no lost updates). With a bare SELECT-then-UPDATE the total drifts.
func TestAuditForUpdateBankTransferConserves(t *testing.T) {
	transfersPerWorker := 200
	if testing.Short() {
		transfersPerWorker = 10
	}
	ctx := context.Background()
	db := mustOpenMem(t)
	defer db.Close()
	const N, start = 8, 1000
	mustExec(t, db, "CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER)")
	for i := 0; i < N; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO acct VALUES (%d, %d)", i, start))
	}
	want := int64(N * start)

	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			x := uint64(seed*2654435761 + 1)
			for k := 0; k < transfersPerWorker; k++ {
				x ^= x << 13
				x ^= x >> 7
				x ^= x << 17
				a := int(x % N)
				b := int((x / N) % N)
				if a == b {
					continue
				}
				for retry := 0; retry < 100; retry++ {
					if _, e := db.Exec(ctx, "BEGIN"); e != nil {
						break
					}
					// A locking read can report a conflict before COMMIT.
					// Roll back instead of using a failed read as a zero balance.
					ba, err := selForUpd(ctx, db, a)
					if err != nil {
						_, _ = db.Exec(ctx, "ROLLBACK")
						continue
					}
					bb, err := selForUpd(ctx, db, b)
					if err != nil {
						_, _ = db.Exec(ctx, "ROLLBACK")
						continue
					}
					if _, err := db.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = %d WHERE id = %d", ba-10, a)); err != nil {
						_, _ = db.Exec(ctx, "ROLLBACK")
						continue
					}
					if _, err := db.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = %d WHERE id = %d", bb+10, b)); err != nil {
						_, _ = db.Exec(ctx, "ROLLBACK")
						continue
					}
					if _, e := db.Exec(ctx, "COMMIT"); e != nil {
						_, _ = db.Exec(ctx, "ROLLBACK")
						continue
					}
					break
				}
			}
		}(w)
	}
	wg.Wait()

	rows, err := db.Query(ctx, "SELECT SUM(bal) FROM acct")
	if err != nil {
		t.Fatalf("sum: %v", err)
	}
	defer rows.Close()
	var total int64
	if rows.Next() {
		_ = rows.Scan(&total)
	}
	if total != want {
		t.Fatalf("total balance = %d, want %d (lost/created money under FOR UPDATE)", total, want)
	}
}

func selForUpd(ctx context.Context, db *DB, id int) (int64, error) {
	rows, err := db.Query(ctx, fmt.Sprintf("SELECT bal FROM acct WHERE id = %d FOR UPDATE", id))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	if !rows.Next() {
		return 0, fmt.Errorf("account %d not found", id)
	}
	var v int64
	if err := rows.Scan(&v); err != nil {
		return 0, err
	}
	return v, nil
}
