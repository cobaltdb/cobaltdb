package storage

import (
	"errors"
	"path/filepath"
	"testing"
)

// A failure while emptying the journal at the end of an epoch leaves its
// state on disk unknown: the backend refuses every later write until the
// database is reopened, and a reopen finds a whole image (old or new). A
// failure before the data file is synced keeps the journal and the backend
// usable.
func TestJournalCommitUnknownRefusesWrites(t *testing.T) {
	for _, tc := range []struct {
		step      string
		unknown   bool
		wantFirst byte // page 1 after reopening a crash copy
	}{
		{"data-sync", false, 'b'},
		{"journal-truncate", true, 'b'}, // journal intact: rolled back
		{"journal-sync", true, 'X'},     // truncated: new image
	} {
		t.Run(tc.step, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "j.db")
			d, err := OpenDisk(path)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			for p := int64(0); p < 3; p++ {
				if _, err := d.WriteAt(journalTestPage('a'+byte(p)), p*PageSize); err != nil {
					t.Fatal(err)
				}
			}
			if err := d.CommitJournal(); err != nil {
				t.Fatal(err)
			}
			if _, err := d.WriteAt(journalTestPage('X'), PageSize); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected " + tc.step + " failure")
			CheckpointTestHook = func(p, step string) error {
				if p == path && step == tc.step {
					return injected
				}
				return nil
			}
			err = d.CommitJournal()
			CheckpointTestHook = nil
			if !errors.Is(err, injected) || errors.Is(err, ErrJournalCommitUnknown) != tc.unknown {
				t.Fatalf("CommitJournal: %v (unknown %v)", err, tc.unknown)
			}
			crashed := filepath.Join(dir, "crashed.db")
			crashCopy(t, path, crashed)

			_, werr := d.WriteAt(journalTestPage('Y'), 2*PageSize)
			serr := d.Sync()
			cerr := d.CommitJournal()
			if tc.unknown {
				for _, e := range []error{werr, serr, cerr} {
					if !errors.Is(e, ErrStorageFailed) || !errors.Is(e, ErrJournalCommitUnknown) {
						t.Fatalf("write after an unknown journal commit: %v", e)
					}
				}
			} else if werr != nil || serr != nil || cerr != nil {
				t.Fatalf("writes after a known-failed commit: %v %v %v", werr, serr, cerr)
			}

			r, err := OpenDisk(crashed)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if got := readPageAt(t, r, 1); got[0] != tc.wantFirst {
				t.Fatalf("page 1 after reopen = %q, want %q", got[0], tc.wantFirst)
			}
			if got := readPageAt(t, r, 0); got[0] != 'a' {
				t.Fatalf("page 0 after reopen = %q", got[0])
			}
		})
	}
}

// WAL.Checkpoint fails the log when the journal commit's outcome is
// unknown, and marks failures after the image was made durable.
func TestWALCheckpointClassifiesImageFailures(t *testing.T) {
	for _, tc := range []struct {
		step               string
		unknown, committed bool
	}{
		{"data-sync", false, false},
		{"journal-sync", true, false},
		{"wal-truncate", false, true},
	} {
		t.Run(tc.step, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "w.db")
			d, err := OpenDisk(path)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			bp := NewBufferPool(16, d)
			wal, err := OpenWAL(path + ".wal")
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			if _, err := d.WriteAt(journalTestPage('a'), 0); err != nil {
				t.Fatal(err)
			}
			if err := d.CommitJournal(); err != nil {
				t.Fatal(err)
			}
			if _, err := d.WriteAt(journalTestPage('b'), 0); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected " + tc.step + " failure")
			CheckpointTestHook = func(_, step string) error {
				if step == tc.step {
					return injected
				}
				return nil
			}
			err = wal.Checkpoint(bp)
			CheckpointTestHook = nil
			if !errors.Is(err, injected) || errors.Is(err, ErrJournalCommitUnknown) != tc.unknown ||
				errors.Is(err, ErrImageCommitted) != tc.committed {
				t.Fatalf("Checkpoint: %v", err)
			}
			if failed := wal.Failure() != nil; failed != tc.unknown {
				t.Fatalf("WAL failed = %v (%v), want %v", failed, wal.Failure(), tc.unknown)
			}
		})
	}
}
