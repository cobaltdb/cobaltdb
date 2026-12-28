package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// TestProductionSoakConcurrentTransfersCheckpointAndCrashRecovery exercises a
// disk-backed CobaltDB MySQL server under concurrent transactional writers,
// concurrent REPEATABLE-READ invariant readers, and live checkpoints, then
// simulates a sudden crash (copying the live DB + WAL without Close) and
// verifies that recovery preserves the exact global balance invariant and
// secondary index consistency.
func TestProductionSoakConcurrentTransfersCheckpointAndCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "soak.db")

	db, err := engine.Open(dbPath, nil)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	const (
		numWriters       = 4
		accountsPerGroup = 4
		totalAccounts    = numWriters * accountsPerGroup
		initialBalance   = 1000
		expectedTotal    = totalAccounts * initialBalance
		transfersPerW    = 25
	)

	if _, err := db.Exec(ctx, `CREATE TABLE accounts (
		id INT PRIMARY KEY,
		grp INT NOT NULL,
		balance INT NOT NULL,
		KEY idx_grp (grp)
	)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for id := 1; id <= totalAccounts; id++ {
		grp := (id-1)/accountsPerGroup + 1
		if _, err := db.Exec(ctx, `INSERT INTO accounts VALUES (?, ?, ?)`, id, grp, initialBalance); err != nil {
			t.Fatalf("seed account %d: %v", id, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("initial checkpoint: %v", err)
	}

	srv := protocol.NewMySQLServer(db, "8.4.6-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	dsn := fmt.Sprintf("root@tcp(%s)/soak?tls=false", srv.Addr().String())
	sqlDB, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	sqlDB.SetMaxOpenConns(numWriters + 6)
	defer func() { _ = sqlDB.Close() }()

	var (
		writersDone atomic.Bool
		committedTx atomic.Int64
		readerViews atomic.Int64
		checkpoints atomic.Int64
		errCh       = make(chan error, 32)
		wg          sync.WaitGroup
	)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// Concurrent writers: each writer transfers funds atomically within its own
	// disjoint account group so transfers test transactional atomicity without
	// artificial cross-worker lock contention, while readers observe global
	// consistency across all groups.
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			baseID := worker*accountsPerGroup + 1
			for iter := 0; iter < transfersPerW; iter++ {
				fromID := baseID + (iter % accountsPerGroup)
				toID := baseID + ((iter + 1) % accountsPerGroup)

				tx, err := sqlDB.BeginTx(ctx, nil)
				if err != nil {
					reportErr(fmt.Errorf("writer %d begin: %w", worker, err))
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = ?`, fromID); err != nil {
					_ = tx.Rollback()
					reportErr(fmt.Errorf("writer %d debit: %w", worker, err))
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 10 WHERE id = ?`, toID); err != nil {
					_ = tx.Rollback()
					reportErr(fmt.Errorf("writer %d credit: %w", worker, err))
					return
				}
				if err := tx.Commit(); err != nil {
					reportErr(fmt.Errorf("writer %d commit: %w", worker, err))
					return
				}
				committedTx.Add(1)
			}
		}(w)
	}

	// Concurrent REPEATABLE-READ readers: each transaction reads SUM(balance)
	// twice and asserts both reads match and equal expectedTotal.
	var readersWG sync.WaitGroup
	for r := 0; r < 4; r++ {
		readersWG.Add(1)
		go func(reader int) {
			defer readersWG.Done()
			for !writersDone.Load() {
				tx, err := sqlDB.BeginTx(ctx, nil)
				if err != nil {
					reportErr(fmt.Errorf("reader %d begin: %w", reader, err))
					return
				}
				var sum1, sum2 int
				if err := tx.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sum1); err != nil {
					_ = tx.Rollback()
					reportErr(fmt.Errorf("reader %d sum1: %w", reader, err))
					return
				}
				if err := tx.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sum2); err != nil {
					_ = tx.Rollback()
					reportErr(fmt.Errorf("reader %d sum2: %w", reader, err))
					return
				}
				_ = tx.Commit()
				if sum1 != expectedTotal || sum2 != expectedTotal {
					reportErr(fmt.Errorf("reader %d invariant broken: sum1=%d sum2=%d want=%d", reader, sum1, sum2, expectedTotal))
					return
				}
				readerViews.Add(1)
			}
		}(r)
	}

	// Background checkpoint loop while traffic is active.
	var cpWG sync.WaitGroup
	cpWG.Add(1)
	go func() {
		defer cpWG.Done()
		for !writersDone.Load() {
			if err := db.Checkpoint(); err != nil {
				reportErr(fmt.Errorf("background checkpoint: %w", err))
				return
			}
			checkpoints.Add(1)
			time.Sleep(25 * time.Millisecond)
		}
	}()

	wg.Wait()
	writersDone.Store(true)
	readersWG.Wait()
	cpWG.Wait()

	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if committedTx.Load() != numWriters*transfersPerW {
		t.Fatalf("committed txns = %d, want %d", committedTx.Load(), numWriters*transfersPerW)
	}

	// Simulate an abrupt crash: copy live DB + WAL files without calling db.Close()
	// and reopen into a fresh engine instance.
	crashedPath := copyForCrash(t, dbPath)
	recovered, err := engine.Open(crashedPath, nil)
	if err != nil {
		t.Fatalf("reopen crashed db: %v", err)
	}
	defer func() { _ = recovered.Close() }()

	var recCount, recSum int
	if err := recovered.QueryRow(ctx, `SELECT COUNT(*), SUM(balance) FROM accounts`).Scan(&recCount, &recSum); err != nil {
		t.Fatalf("recovered summary: %v", err)
	}
	if recCount != totalAccounts || recSum != expectedTotal {
		t.Fatalf("post-crash invariant mismatch: count=%d (want %d), sum=%d (want %d)",
			recCount, totalAccounts, recSum, expectedTotal)
	}

	// Verify secondary index (idx_grp) consistency across all groups after crash recovery.
	for grp := 1; grp <= numWriters; grp++ {
		var grpSum int
		if err := recovered.QueryRow(ctx, `SELECT SUM(balance) FROM accounts WHERE grp = ?`, grp).Scan(&grpSum); err != nil {
			t.Fatalf("recovered grp %d sum: %v", grp, err)
		}
		if grpSum != accountsPerGroup*initialBalance {
			t.Fatalf("post-crash grp %d sum = %d, want %d", grp, grpSum, accountsPerGroup*initialBalance)
		}
	}

	t.Logf("soak passed: committed_tx=%d reader_views=%d checkpoints=%d recovered_sum=%d",
		committedTx.Load(), readerViews.Load(), checkpoints.Load(), recSum)
}
