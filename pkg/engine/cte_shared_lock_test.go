package engine

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// A WITH query held the catalog lock exclusively for its whole run (its
// CTEs were registered in the shared view and result maps), so a slow
// report stalled every other statement, reads and writes, until it ended.
func TestWithQueryDoesNotBlockOtherStatements(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10), (2, 20)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		rows, err := db.Query(ctx, "WITH d AS (SELECT SLEEP(2) AS s, v FROM t WHERE id = 1) SELECT s, v FROM d")
		if err == nil {
			for rows.Next() {
			}
			rows.Close()
		}
		done <- err
	}()
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (3, 30)"); err != nil {
		t.Fatal(err)
	}
	var v int64
	if err := db.QueryRow(ctx, "SELECT v FROM t WHERE id = 3").Scan(&v); err != nil || v != 30 {
		t.Fatalf("point read during the WITH query: %d, %v", v, err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("an INSERT and a point read waited %v for a running WITH query", took)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Concurrent WITH queries keep their CTEs to themselves: the same names
// in several statements at once, recursive ones included, and a CTE
// shadowing a real view while other statements read that view.
func TestConcurrentWithQueriesKeepTheirCTEs(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60), (7, 70), (8, 80)",
		"CREATE VIEW c AS SELECT 7 AS w",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	queryInt := func(q string, args ...interface{}) (int64, error) {
		var n int64
		err := db.QueryRow(ctx, q, args...).Scan(&n)
		return n, err
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 1; g <= 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				checks := []struct {
					q    string
					arg  interface{}
					want int64
				}{
					{"WITH c AS (SELECT v FROM t WHERE id = ?), c2 AS (SELECT v * 2 AS w FROM c) SELECT w FROM c2", g, int64(g * 20)},
					{"WITH c (w) AS (SELECT v + 1 FROM t WHERE id = ?) SELECT w FROM c", g, int64(g*10 + 1)},
					{"WITH RECURSIVE c (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < ?) SELECT SUM(n) FROM c", g * 10, int64(g * 10 * (g*10 + 1) / 2)},
					{"SELECT w + ? - ? FROM c", g, 7},
					{"SELECT (SELECT COUNT(*) FROM (WITH RECURSIVE c (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < ?) SELECT n FROM c) x)", g, int64(g)},
				}
				for _, ch := range checks {
					var got int64
					var err error
					if ch.q == "SELECT w + ? - ? FROM c" {
						got, err = queryInt(ch.q, g, g)
					} else {
						got, err = queryInt(ch.q, ch.arg)
					}
					if err != nil || got != ch.want {
						errs <- fmt.Errorf("goroutine %d: %s (%v): got %d, %v; want %d", g, ch.q, ch.arg, got, err, ch.want)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	// The statements' CTEs are gone: c is the real view again, and no CTE
	// was listed as a view while they ran.
	if n, err := queryInt("SELECT w FROM c"); err != nil || n != 7 {
		t.Fatalf("view c after the WITH queries: %d, %v", n, err)
	}
	if n, err := queryInt("SELECT COUNT(*) FROM information_schema.VIEWS"); err != nil || n != 1 {
		t.Fatalf("information_schema.VIEWS lists %d views, %v", n, err)
	}
}
