package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A job queue claims work with
//
//	SELECT ... WHERE status = 'new' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
//
// The single-table FOR UPDATE path locked every row its WHERE matched,
// ignoring LIMIT, so the first worker locked every pending job. SKIP
// LOCKED and NOWAIT were parsed and ignored, so a second worker waited
// for the first instead of taking the next job (or failing at once with
// NOWAIT, MySQL 3572). As in InnoDB:
//   - FOR UPDATE ... LIMIT n locks the rows it returns;
//   - SKIP LOCKED returns the next rows nobody holds;
//   - NOWAIT fails at once on a held row.
func TestForUpdateSkipLockedAndNowait(t *testing.T) {
	ctx := context.Background()
	db, err := Open(t.TempDir()+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE jobs (id INT PRIMARY KEY, status VARCHAR(10), KEY jobs_status (status))",
		"INSERT INTO jobs VALUES (1,'new'),(2,'new'),(3,'done'),(4,'new'),(5,'new')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	// Transactions are bound to the goroutine that uses them; each call
	// runs on its own goroutine, as each worker would.
	on := func(f func()) {
		done := make(chan struct{})
		go func() { defer close(done); f() }()
		<-done
	}
	claim := func(tx *Tx, sql string) (got string, err error) {
		on(func() { got, err = claimOn(ctx, tx, sql) })
		return got, err
	}
	begin := func() *Tx {
		var tx *Tx
		on(func() {
			var err error
			if tx, err = db.Begin(ctx); err != nil {
				t.Error(err)
			}
		})
		return tx
	}
	rollback := func(tx *Tx) { on(func() { _ = tx.Rollback() }) }
	const next = "SELECT id FROM jobs WHERE status = 'new' ORDER BY id LIMIT 1 FOR UPDATE"

	a := begin()
	defer rollback(a)
	if got, err := claim(a, next); err != nil || got != "1" {
		t.Fatalf("worker A: %q, %v; want 1", got, err)
	}
	b := begin()
	defer rollback(b)
	// SKIP LOCKED: the next free job.
	if got, err := claim(b, next+" SKIP LOCKED"); err != nil || got != "2" {
		t.Fatalf("worker B SKIP LOCKED: %q, %v; want 2", got, err)
	}
	c := begin()
	defer rollback(c)
	if got, err := claim(c, "SELECT id FROM jobs WHERE status = 'new' ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED"); err != nil || got != "4,5" {
		t.Fatalf("worker C SKIP LOCKED LIMIT 2: %q, %v; want 4,5", got, err)
	}
	d := begin()
	defer rollback(d)
	// Every new job is held: SKIP LOCKED returns nothing, NOWAIT fails.
	if got, err := claim(d, next+" SKIP LOCKED"); err != nil || got != "" {
		t.Fatalf("worker D SKIP LOCKED: %q, %v; want none", got, err)
	}
	start := time.Now()
	if _, err := claim(d, next+" NOWAIT"); !errors.Is(err, catalog.ErrLockNowait) {
		t.Fatalf("worker D NOWAIT: %v, want ErrLockNowait", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("NOWAIT waited %v", time.Since(start))
	}
	// A row nobody holds is still returned with NOWAIT.
	if got, err := claim(d, "SELECT id FROM jobs WHERE id = 3 FOR UPDATE NOWAIT"); err != nil || got != "3" {
		t.Fatalf("NOWAIT on a free row: %q, %v; want 3", got, err)
	}
	// Worker A finishes its job; B's plain FOR UPDATE of A's job would
	// have waited before, A's commit releases it.
	var commitErr error
	on(func() {
		if _, err := a.Exec(ctx, "UPDATE jobs SET status = 'done' WHERE id = 1"); err != nil {
			commitErr = err
			return
		}
		commitErr = a.Commit()
	})
	if commitErr != nil {
		t.Fatal(commitErr)
	}
	if got, err := claim(d, next+" SKIP LOCKED"); err != nil || got != "" {
		t.Fatalf("after A's commit: %q, %v; want none (2, 4, 5 still held)", got, err)
	}
}

func claimOn(ctx context.Context, tx *Tx, sql string) (string, error) {
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id interface{}
		if err := rows.Scan(&id); err != nil {
			return "", err
		}
		ids = append(ids, fmt.Sprint(id))
	}
	return strings.Join(ids, ","), nil
}
