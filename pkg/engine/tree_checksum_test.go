package engine

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// TestOpenRejectsFlippedRowBytes pins P4: a byte flipped on disk inside a
// committed row used to come back as a silently changed value. Table trees
// now carry a checksum, so Open fails instead of serving damaged rows.
func TestOpenRejectsFlippedRowBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bitrot.db")
	ctx := context.Background()
	opts := &Options{CoreStorage: CoreStorage{CacheSize: 256}}

	db, err := Open(path, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mustExec(t, db, "CREATE TABLE acct (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER)")
	if _, err := db.Exec(ctx, "INSERT INTO acct VALUES (1, 'alice-UNIQUEMARK', 100)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(b, []byte("alice-UNIQUEMARK"))
	if i < 0 {
		t.Fatal("row bytes not found in the data file")
	}
	b[i] = 'm'
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, opts)
	if err == nil {
		var owner string
		qerr := db.QueryRow(ctx, "SELECT owner FROM acct WHERE id = 1").Scan(&owner)
		_ = db.Close()
		if errors.Is(qerr, storage.ErrPageChecksum) {
			return // a paged tree reads its pages when used: the read fails
		}
		t.Fatalf("Open accepted a damaged data file; owner reads back as %q (%v)", owner, qerr)
	}
	if !errors.Is(err, btree.ErrTreeChecksum) {
		t.Fatalf("Open error = %v, want btree.ErrTreeChecksum", err)
	}
}
