package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// A buffered INSERT runs without the catalog lock, and its BEFORE/AFTER
// triggers ran there too, so their statements (which read the catalog's
// table and tree maps) raced with DDL: RENAME TABLE of any table rewrote
// those maps under them (concurrent map read and write, which crashes the
// process). Run with -race.
func TestInsertTriggersDoNotRaceRenameTable(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "trg.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE orders (id INTEGER PRIMARY KEY AUTO_INCREMENT, qty INTEGER)",
		"CREATE TABLE totals (id INTEGER PRIMARY KEY, n INTEGER)",
		"INSERT INTO totals VALUES (1, 0)",
		"CREATE TABLE log (id INTEGER PRIMARY KEY AUTO_INCREMENT, qty INTEGER)",
		"CREATE TRIGGER orders_ai AFTER INSERT ON orders FOR EACH ROW BEGIN UPDATE totals SET n = n + NEW.qty WHERE id = 1; INSERT INTO log (qty) VALUES (NEW.qty); END",
		"CREATE TABLE ren_a (id INTEGER PRIMARY KEY)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		names := [2]string{"ren_a", "ren_b"}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			from, to := names[i%2], names[(i+1)%2]
			if _, err := db.Exec(ctx, fmt.Sprintf("RENAME TABLE %s TO %s", from, to)); err != nil {
				t.Errorf("rename: %v", err)
				return
			}
		}
	}()

	const writers, perWriter = 4, 50
	var iwg sync.WaitGroup
	for w := 0; w < writers; w++ {
		iwg.Add(1)
		go func() {
			defer iwg.Done()
			for i := 0; i < perWriter; i++ {
				if _, err := db.Exec(ctx, "INSERT INTO orders (qty) VALUES (2)"); err != nil {
					t.Errorf("insert: %v", err)
					return
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { iwg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("inserts did not finish (deadlock?)")
	}
	close(stop)
	wg.Wait()

	rows, err := db.Query(ctx, "SELECT n, (SELECT COUNT(*) FROM log) FROM totals WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n, logged int64
	if !rows.Next() {
		t.Fatal("no totals row")
	}
	if err := rows.Scan(&n, &logged); err != nil {
		t.Fatal(err)
	}
	if want := int64(writers * perWriter); n != 2*want || logged != want {
		t.Fatalf("totals.n = %d, log rows = %d; want %d and %d", n, logged, 2*want, want)
	}
}
