package engine

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestFullTextPostingsIncremental: the in-memory postings MATCH prunes
// with are built once and kept current by the table tree's write observer.
// Random writes (autocommit, multi-row, explicit transactions committed
// and rolled back) go to a table with a FULLTEXT index and to a mirror
// without one, whose MATCH reads every row; both must return the same
// rows, and the writes must not rebuild the postings.
func TestFullTextPostingsIncremental(t *testing.T) {
	for _, mode := range []string{"disk", "memory"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "fts.db")
			}
			db, err := Open(path, DefaultOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			testFullTextPostingsIncremental(t, db)
		})
	}
}

func testFullTextPostingsIncremental(t *testing.T, db *DB) {
	ctx := context.Background()
	words := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot",
		"golf", "hotel", "india", "juliet", "kilo", "lima"}
	rng := rand.New(rand.NewSource(7))
	body := func() string {
		n := 1 + rng.Intn(3)
		parts := make([]string, n)
		for i := range parts {
			parts[i] = words[rng.Intn(len(words))]
		}
		return strings.Join(parts, " ")
	}

	mustExec(t, db, "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT, n INTEGER)")
	mustExec(t, db, "CREATE TABLE m (id INTEGER PRIMARY KEY, body TEXT, n INTEGER)")
	mustExec(t, db, "CREATE INDEX d_n ON d(n)") // commits with index updates bump the guard version
	both := func(format string, args ...interface{}) {
		t.Helper()
		for _, tbl := range []string{"d", "m"} {
			mustExec(t, db, fmt.Sprintf(format, append([]interface{}{tbl}, args...)...))
		}
	}
	nextID := 1
	for i := 0; i < 400; i++ {
		both("INSERT INTO %s VALUES (%d, '%s', %d)", nextID, body(), i%7)
		nextID++
	}
	mustExec(t, db, "CREATE FULLTEXT INDEX ft ON d(body)")

	ids := func(tbl, against string) string {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT id FROM "+tbl+" WHERE MATCH(body) AGAINST("+against+") ORDER BY id")
		if err != nil {
			t.Fatalf("%s AGAINST(%s): %v", tbl, against, err)
		}
		defer rows.Close()
		var sb strings.Builder
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			sb.WriteString(toStrEng(v))
			sb.WriteByte(',')
		}
		return sb.String()
	}
	compare := func(step int) {
		t.Helper()
		w1, w2 := words[rng.Intn(len(words))], words[rng.Intn(len(words))]
		for _, against := range []string{
			"'" + w1 + "'",
			"'" + w1 + " " + w2 + "'",
			"'+" + w1 + " +" + w2 + "' IN BOOLEAN MODE",
		} {
			if got, want := ids("d", against), ids("m", against); got != want {
				t.Fatalf("step %d: AGAINST(%s) with postings = %q, full read = %q", step, against, got, want)
			}
		}
	}

	compare(-1) // builds the postings
	builds := db.catalog.FTSPostingsBuilds()
	prunes := db.catalog.FTSIndexPrunes()

	for step := 0; step < 300; step++ {
		switch op := rng.Intn(10); {
		case op < 3:
			both("INSERT INTO %s VALUES (%d, '%s', %d)", nextID, body(), step%7)
			nextID++
		case op < 5:
			both("UPDATE %s SET body = '%s' WHERE id = %d", body(), 1+rng.Intn(nextID-1))
		case op < 6:
			both("UPDATE %s SET body = '%s', n = n + 1 WHERE id = %d", body(), 1+rng.Intn(nextID-1))
		case op < 7:
			both("DELETE FROM %s WHERE id = %d", 1+rng.Intn(nextID-1))
		case op < 8:
			both("INSERT INTO %s VALUES (%d, '%s', 1), (%d, '%s', 2)", nextID, body(), nextID+1, body())
			nextID += 2
		default:
			commit := rng.Intn(2) == 0
			id, b := 1+rng.Intn(nextID-1), body()
			for _, tbl := range []string{"d", "m"} {
				tx, err := db.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET body = '%s' WHERE id = %d", tbl, b, id)); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (%d, '%s', 3)", tbl, nextID, b)); err != nil {
					t.Fatal(err)
				}
				if commit {
					err = tx.Commit()
				} else {
					err = tx.Rollback()
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			nextID++
		}
		compare(step)
	}
	if got := db.catalog.FTSPostingsBuilds() - builds; got != 0 {
		t.Errorf("writes rebuilt the postings %d times, want 0 (kept by the observer)", got)
	}
	if db.catalog.FTSIndexPrunes() == prunes {
		t.Errorf("MATCH never pruned through the postings")
	}
}

// TestFullTextPostingsConcurrentWrites: rows committed while other
// goroutines run MATCH (and build or fold the postings) are all found
// once the writers are done.
func TestFullTextPostingsConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "fts.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT)")
	for i := 1; i <= 200; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO d VALUES (%d, 'filler text number %d')", i, i))
	}
	mustExec(t, db, "CREATE FULLTEXT INDEX ft ON d(body)")

	count := func(word string) (int, error) {
		rows, err := db.Query(ctx, "SELECT COUNT(*) FROM d WHERE MATCH(body) AGAINST('"+word+"')")
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var n interface{}
		if rows.Next() {
			if err := rows.Scan(&n); err != nil {
				return 0, err
			}
		}
		var v int
		fmt.Sscan(toStrEng(n), &v)
		return v, rows.Err()
	}

	const writers, perWriter = 4, 50
	done := make(chan struct{})
	errs := make(chan error, writers+2)
	var readers sync.WaitGroup
	for r := 0; r < 2; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, err := count("zulu"); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := 1000 + w*perWriter + i
				if _, err := db.Exec(ctx, fmt.Sprintf("INSERT INTO d VALUES (%d, 'zulu row %d')", id, id)); err != nil {
					errs <- err
					return
				}
				if i%10 == 0 {
					if _, err := db.Exec(ctx, fmt.Sprintf("UPDATE d SET body = 'yankee filler' WHERE id = %d", 1+w*10+i/10)); err != nil {
						errs <- err
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(done)
	readers.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n, err := count("zulu"); err != nil || n != writers*perWriter {
		t.Fatalf("MATCH zulu = %d (%v), want %d", n, err, writers*perWriter)
	}
	if n, err := count("yankee"); err != nil || n != writers*perWriter/10 {
		t.Fatalf("MATCH yankee = %d (%v), want %d", n, err, writers*perWriter/10)
	}
}

// TestFullTextPostingsMemoryBound: postings past SetFTSPostingsMaxBytes
// are not kept, and MATCH reads the rows instead.
func TestFullTextPostingsMemoryBound(t *testing.T) {
	prev := catalog.SetFTSPostingsMaxBytes(1024)
	defer catalog.SetFTSPostingsMaxBytes(prev)
	ctx := context.Background()
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT)")
	for i := 1; i <= 300; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO d VALUES (%d, 'word%d common%d')", i, i, i%3))
	}
	mustExec(t, db, "CREATE FULLTEXT INDEX ft ON d(body)")
	prunes := db.catalog.FTSIndexPrunes()
	rows, err := db.Query(ctx, "SELECT id FROM d WHERE MATCH(body) AGAINST('word17')")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, toStrEng(v))
	}
	rows.Close()
	if strings.Join(got, ",") != "17" {
		t.Fatalf("MATCH word17 = %v, want [17]", got)
	}
	if db.catalog.FTSIndexPrunes() != prunes || db.catalog.FTSPostingsBuilds() != 0 {
		t.Fatalf("postings over the bound were used (prunes %d -> %d, builds %d)",
			prunes, db.catalog.FTSIndexPrunes(), db.catalog.FTSPostingsBuilds())
	}
}
