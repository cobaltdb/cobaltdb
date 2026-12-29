package catalog_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// The move of legacy unique prefix indexes (whole-value keys, no
// PrefixLengths) to prefix keys is chosen by an explicit REINDEX only, and
// is one operation with its persistence: a failure before the change is
// durable leaves the whole-value indexes in the live handle and in a crash
// copy of the files taken at the failure, an ambiguous journal result
// stops writes until the database is reopened, and a failure after the
// change became durable reports it as made.

const transitionDDL = "CREATE TABLE lg (id INT PRIMARY KEY, s VARCHAR(20), t VARCHAR(20), " +
	"UNIQUE KEY u (s(3)), UNIQUE KEY v (t(2)), KEY n (s))"

// legacyTransitionDB creates lg with one row, makes u and v legacy, and
// reopens the file.
func legacyTransitionDB(t *testing.T, path string) *engine.DB {
	t.Helper()
	db, err := engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	legacyExec(t, db, transitionDDL)
	legacyExec(t, db, "INSERT INTO lg VALUES (1, 'abc-one', 'xy1')")
	for _, name := range []string{"u", "v"} {
		if err := catalog.LegacyPrefixKeysForTest(db.GetCatalog(), indexNamed(t, db, name).Name); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, legacyOpts()); err != nil {
		t.Fatal(err)
	}
	expectGeneration(t, db, "legacy")
	return db
}

func indexNamed(t *testing.T, db *engine.DB, display string) catalog.IndexDef {
	t.Helper()
	for _, idx := range db.GetCatalog().GetTableIndexes("lg") {
		if idx.DisplayName() == display {
			return idx
		}
	}
	t.Fatalf("lg has no index %s", display)
	return catalog.IndexDef{}
}

// expectGeneration checks u and v: "legacy" (no PrefixLengths, whole
// values compared) or "prefix" ([3] and [2], prefixes compared). It writes
// nothing.
func expectGeneration(t *testing.T, db *engine.DB, gen string) {
	t.Helper()
	u, v := indexNamed(t, db, "u").PrefixLengths, indexNamed(t, db, "v").PrefixLengths
	switch gen {
	case "legacy":
		if u != nil || v != nil {
			t.Fatalf("want legacy indexes, PrefixLengths u %v v %v", u, v)
		}
		if got := db.GetCatalog().LegacyUniquePrefixIndexes(); !reflect.DeepEqual(got, []string{"lg.u", "lg.v"}) {
			t.Fatalf("LegacyUniquePrefixIndexes %v", got)
		}
	case "prefix":
		if !reflect.DeepEqual(u, []int{3}) || !reflect.DeepEqual(v, []int{2}) {
			t.Fatalf("want prefix-keyed indexes, PrefixLengths u %v v %v", u, v)
		}
		if got := db.GetCatalog().LegacyUniquePrefixIndexes(); len(got) != 0 {
			t.Fatalf("LegacyUniquePrefixIndexes %v", got)
		}
	}
}

// expectRows checks the rows, that CHECK TABLE finds every index matching
// them and that each value is found by its whole value.
func expectRows(t *testing.T, db *engine.DB, want string) {
	t.Helper()
	if got := legacyRows(t, db, "SELECT id, s, t FROM lg ORDER BY id"); got != want {
		t.Fatalf("rows %q, want %q", got, want)
	}
	if got := legacyRows(t, db, "CHECK TABLE lg"); !strings.HasSuffix(got, "|status|OK") {
		t.Fatalf("CHECK TABLE lg: %s", got)
	}
	for _, r := range strings.Split(want, ";") {
		p := strings.Split(r, "|")
		if got := legacyRows(t, db, "SELECT id FROM lg WHERE s = '"+p[1]+"'"); got != p[0] {
			t.Fatalf("lookup of s %s: %q, want %s", p[1], got, p[0])
		}
		if got := legacyRows(t, db, "SELECT id FROM lg WHERE t = '"+p[2]+"'"); got != p[0] {
			t.Fatalf("lookup of t %s: %q, want %s", p[2], got, p[0])
		}
	}
}

// expectSemantics writes to lg: under legacy indexes a value sharing only
// the prefix is taken (and removed again), under prefix keys it is a
// duplicate; an exact duplicate is refused by both.
func expectSemantics(t *testing.T, db *engine.DB, gen string) {
	t.Helper()
	legacyDup(t, db, "INSERT INTO lg VALUES (90, 'abc-one', 'zz90')", map[string]string{
		"legacy": "Duplicate entry 'abc-one' for key 'lg.u'",
		"prefix": "Duplicate entry 'abc' for key 'lg.u'",
	}[gen])
	if gen == "legacy" {
		legacyExec(t, db, "INSERT INTO lg VALUES (91, 'abc-91', 'xy91')")
		legacyExec(t, db, "DELETE FROM lg WHERE id = 91")
		return
	}
	legacyDup(t, db, "INSERT INTO lg VALUES (91, 'qqq-91', 'xy91')", "Duplicate entry 'xy' for key 'lg.v'")
}

func reopenCopy(t *testing.T, path string) *engine.DB {
	t.Helper()
	db, err := engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// REPAIR TABLE rebuilds the indexes as they are and CHECK TABLE only
// looks: neither moves a legacy index to prefix keys.
func TestRepairAndCheckKeepLegacyPrefixIndexes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repair.db")
	db := legacyTransitionDB(t, path)
	if got := legacyRows(t, db, "CHECK TABLE lg"); !strings.HasSuffix(got, "|status|OK") {
		t.Fatalf("CHECK TABLE lg: %s", got)
	}
	expectGeneration(t, db, "legacy")
	// InnoDB's answer is a note; the index format is kept.
	if got := legacyRows(t, db, "REPAIR TABLE lg"); !strings.HasSuffix(got, "|repair|note|The storage engine for the table doesn't support repair") {
		t.Fatalf("REPAIR TABLE lg: %s", got)
	}
	expectGeneration(t, db, "legacy")
	expectRows(t, db, "1|abc-one|xy1")
	expectSemantics(t, db, "legacy")
	legacyExec(t, db, "INSERT INTO lg VALUES (2, 'abc-two', 'xy2')")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = reopenCopy(t, path)
	expectGeneration(t, db, "legacy")
	expectRows(t, db, "1|abc-one|xy1;2|abc-two|xy2")
	expectSemantics(t, db, "legacy")
}

// The ordinary rebuild that REINDEX runs as well fails (index n's scan):
// no index moves.
func TestReindexRebuildFailureKeepsLegacyPrefixIndexes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rebuild.db")
	db := legacyTransitionDB(t, path)
	defer func() { _ = db.Close() }()
	restore := catalog.FailIndexScanForTest(db.GetCatalog(), indexNamed(t, db, "n").Name, errors.New("injected final rebuild scan failure"))
	_, err := db.Exec(context.Background(), "REINDEX lg")
	crash := crashCopy(t, path) // the files as the failure left them
	restore()
	if err == nil || !strings.Contains(err.Error(), "injected final rebuild scan failure") {
		t.Fatalf("REINDEX with a failing rebuild: %v", err)
	}
	if strings.Contains(err.Error(), "moved") {
		t.Fatalf("a failed REINDEX reports a move: %v", err)
	}
	expectGeneration(t, db, "legacy")
	expectRows(t, db, "1|abc-one|xy1")
	expectSemantics(t, db, "legacy")

	cdb := reopenCopy(t, crash)
	expectGeneration(t, cdb, "legacy")
	expectRows(t, cdb, "1|abc-one|xy1")
	expectSemantics(t, cdb, "legacy")
}

// The second of two adoptions fails after the first one changed: both
// stay legacy, also in a crash copy taken at that point.
func TestReindexSecondAdoptionFailureRestoresBoth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "second.db")
	db := legacyTransitionDB(t, path)
	defer func() { _ = db.Close() }()
	vName := indexNamed(t, db, "v").Name
	var crash string
	defer catalog.SetAdoptPrefixKeysHookForTest(func(index string) error {
		if index != vName {
			return nil // u: moved before v's hook runs (keys order u, v)
		}
		// The hook runs under the catalog lock: only files are read here.
		crash = crashCopy(t, path)
		return errors.New("injected failure of the second adoption")
	})()
	_, err := db.Exec(context.Background(), "REINDEX lg")
	if err == nil || !strings.Contains(err.Error(), "injected failure of the second adoption") {
		t.Fatalf("REINDEX: %v", err)
	}
	expectGeneration(t, db, "legacy")
	expectRows(t, db, "1|abc-one|xy1")
	expectSemantics(t, db, "legacy")
	cdb := reopenCopy(t, crash)
	expectGeneration(t, cdb, "legacy")
	expectRows(t, cdb, "1|abc-one|xy1")
}

// A storage step of the persistence that follows the adoption fails. The
// live handle and a crash copy taken at that step show what each outcome
// leaves.
func TestReindexPersistenceFailure(t *testing.T) {
	cases := []struct {
		step string
		// live: generation in the handle; crash: in the crash copy and in
		// the files after Close; writes: whether the handle still writes.
		live, crash string
		writes      bool
		errHas      string
	}{
		// Not durable: the journal still holds the old image.
		{step: "data-sync", live: "legacy", crash: "legacy", writes: true, errHas: "keep whole-value keys"},
		// Ambiguous: the journal may or may not have been emptied.
		{step: "journal-truncate", live: "prefix", crash: "legacy", writes: false, errHas: "outcome is unknown"},
		{step: "journal-sync", live: "prefix", crash: "prefix", writes: false, errHas: "outcome is unknown"},
		// Durable: the epoch ended, the WAL truncation after it failed.
		{step: "wal-truncate", live: "prefix", crash: "prefix", writes: true, errHas: "were saved"},
	}
	for _, tc := range cases {
		t.Run(tc.step, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "persist.db")
			db := legacyTransitionDB(t, path)
			// A committed write after the last checkpoint, for WAL replay.
			legacyExec(t, db, "INSERT INTO lg VALUES (2, 'mno-two', 'pq2')")
			var crash string
			fired := 0
			storage.CheckpointTestHook = func(_, step string) error {
				if step != tc.step {
					return nil
				}
				fired++
				crash = crashCopy(t, path)
				return errors.New("injected " + step + " failure")
			}
			_, err := db.Exec(context.Background(), "REINDEX lg")
			storage.CheckpointTestHook = nil
			if fired != 1 {
				t.Fatalf("step %s ran %d times", tc.step, fired)
			}
			if err == nil || !strings.Contains(err.Error(), "injected "+tc.step+" failure") || !strings.Contains(err.Error(), tc.errHas) {
				t.Fatalf("REINDEX: %v (want it to name the failure and %q)", err, tc.errHas)
			}
			expectGeneration(t, db, tc.live)
			expectRows(t, db, "1|abc-one|xy1;2|mno-two|pq2")
			_, werr := db.Exec(context.Background(), "INSERT INTO lg VALUES (3, 'rst-3', 'uv3')")
			if tc.writes && werr != nil {
				t.Fatalf("write after the failure: %v", werr)
			}
			if !tc.writes && (werr == nil || !strings.Contains(werr.Error(), "reopen")) {
				t.Fatalf("write after an unknown outcome: %v, want it refused until reopen", werr)
			}
			want := "1|abc-one|xy1;2|mno-two|pq2"
			if tc.writes {
				want += ";3|rst-3|uv3"
				expectSemantics(t, db, tc.live)
			}

			cdb := reopenCopy(t, crash)
			expectGeneration(t, cdb, tc.crash)
			expectRows(t, cdb, "1|abc-one|xy1;2|mno-two|pq2")
			expectSemantics(t, cdb, tc.crash)

			closeErr := db.Close()
			if tc.writes && closeErr != nil {
				t.Fatalf("Close: %v", closeErr)
			}
			rdb := reopenCopy(t, path)
			gen := tc.crash
			if tc.writes {
				gen = tc.live
			}
			expectGeneration(t, rdb, gen)
			expectRows(t, rdb, want)
		})
	}
}

// While REINDEX moves and saves the indexes, writers, readers and
// checkpoints wait or skip: a write issued meanwhile runs against the
// finished prefix keys.
func TestReindexAdoptionExcludesWritersAndCheckpoints(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.db")
	db := legacyTransitionDB(t, path)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	insertDone := make(chan error, 1)
	selectDone := make(chan string, 1)
	checkpointDone := make(chan error, 1)
	fired := false
	storage.CheckpointTestHook = func(_, step string) error {
		if step != "data-sync" || fired {
			return nil
		}
		fired = true
		go func() {
			_, err := db.Exec(ctx, "INSERT INTO lg VALUES (2, 'abc-two', 'xy2')")
			insertDone <- err
		}()
		go func() { selectDone <- legacyRows(t, db, "SELECT COUNT(*) FROM lg") }()
		go func() { checkpointDone <- db.Checkpoint() }()
		// The checkpoint skips at once: the adoption holds its lock.
		select {
		case err := <-checkpointDone:
			if err != nil {
				t.Errorf("checkpoint during the adoption: %v", err)
			}
		case <-time.After(200 * time.Millisecond):
			t.Error("a checkpoint waited on the adoption instead of skipping it")
		}
		select {
		case err := <-insertDone:
			t.Errorf("a write finished during the adoption: %v", err)
		case got := <-selectDone:
			t.Errorf("a read finished during the adoption: %s", got)
		case <-time.After(300 * time.Millisecond):
		}
		return nil
	}
	_, err := db.Exec(ctx, "REINDEX lg")
	storage.CheckpointTestHook = nil
	if err != nil {
		t.Fatal(err)
	}
	if !fired {
		t.Fatal("the adoption's journal commit never ran")
	}
	var dup *catalog.DuplicateKeyError
	if err := <-insertDone; !errors.As(err, &dup) || dup.MySQLMessage() != "Duplicate entry 'abc' for key 'lg.u'" {
		t.Fatalf("write issued during the adoption: %v, want the prefix duplicate", err)
	}
	if got := <-selectDone; got != "1" {
		t.Fatalf("read issued during the adoption: %s", got)
	}
	expectGeneration(t, db, "prefix")
	expectRows(t, db, "1|abc-one|xy1")
}

// The move is not transactional, so it is refused inside a transaction.
func TestReindexAdoptionRefusedInTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "txn.db")
	db := legacyTransitionDB(t, path)
	defer func() { _ = db.Close() }()
	tx, err := db.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(context.Background(), "REINDEX lg"); err == nil || !strings.Contains(err.Error(), "outside a transaction") {
		t.Fatalf("REINDEX in a transaction: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	expectGeneration(t, db, "legacy")
	legacyExec(t, db, "REINDEX lg")
	expectGeneration(t, db, "prefix")
	expectSemantics(t, db, "prefix")
}
