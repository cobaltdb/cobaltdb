package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// TestFullTextPostingsSeeSingleRowCommits: MATCH prunes candidates with
// in-memory postings, once cached by the table's applyGuard version (now
// kept current by a tree write observer). A commit of
// one row with no index update (the single-write fast path of
// CommitTransaction, which every disk autocommit INSERT/UPDATE of such a
// table takes) applies without bumping that version, so on a disk database
// the cached postings went stale and MATCH missed rows written after its
// first run. The in-memory test (TestAuditFTSMatchesLiveContent) did not
// see it: direct writes bump the global version.
func TestFullTextPostingsSeeSingleRowCommits(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "fts.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mustExec(t, db, "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT)")
	mustExec(t, db, "INSERT INTO d VALUES (1,'apple banana'),(2,'cherry grape'),(3,'lemon melon')")
	mustExec(t, db, "CREATE FULLTEXT INDEX ft ON d(body)")

	ids := func(against string) string {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT id FROM d WHERE MATCH(body) AGAINST("+against+") ORDER BY id")
		if err != nil {
			t.Fatalf("AGAINST(%s): %v", against, err)
		}
		defer rows.Close()
		out := ""
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out += toStrEng(v)
		}
		return out
	}
	check := func(step, against, want string) {
		t.Helper()
		if got := ids(against); got != want {
			t.Errorf("%s: AGAINST(%s) = %q, want %q", step, against, got, want)
		}
	}

	check("before writes", "'apple'", "1") // builds the postings

	mustExec(t, db, "UPDATE d SET body = 'zebra quokka' WHERE id = 2")
	check("after UPDATE", "'zebra'", "2")
	check("after UPDATE", "'cherry'", "")

	mustExec(t, db, "INSERT INTO d VALUES (4, 'walrus otter')")
	check("after INSERT", "'walrus'", "4")
	check("after INSERT, boolean", "'+walrus +otter' IN BOOLEAN MODE", "4")

	mustExec(t, db, "DELETE FROM d WHERE id = 1")
	check("after DELETE", "'apple'", "")

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE d SET body = 'narwhal' WHERE id = 3"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("after explicit transaction", "'narwhal'", "3")
	check("after explicit transaction", "'lemon'", "")
}
