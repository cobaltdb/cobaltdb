package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func journalTestPage(b byte) []byte { return bytes.Repeat([]byte{b}, PageSize) }

// crashCopy copies the data file and its journal as a crash right now would
// leave them, without closing the backend.
func crashCopy(t *testing.T, src, dst string) {
	t.Helper()
	for _, suffix := range []string{"", "-journal"} {
		b, err := os.ReadFile(src + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst+suffix, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func readPageAt(t *testing.T, d *DiskBackend, page int64) []byte {
	t.Helper()
	buf := make([]byte, PageSize)
	if _, err := d.ReadAt(buf, page*PageSize); err != nil {
		t.Fatalf("read page %d: %v", page, err)
	}
	return buf
}

func TestJournalRollsBackAnInterruptedEpoch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "j.db")
	d, err := OpenDisk(path)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for p := int64(0); p < 4; p++ {
		if _, err := d.WriteAt(journalTestPage('a'+byte(p)), p*PageSize); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.CommitJournal(); err != nil {
		t.Fatal(err)
	}

	// An epoch that overwrites pages 1 and 2 (page 2 twice), grows the file
	// and is then interrupted.
	for _, w := range []struct {
		page int64
		b    byte
	}{{1, 'X'}, {2, 'Y'}, {2, 'Z'}, {6, 'N'}} {
		if _, err := d.WriteAt(journalTestPage(w.b), w.page*PageSize); err != nil {
			t.Fatal(err)
		}
	}
	if got := readPageAt(t, d, 2); got[0] != 'Z' {
		t.Fatalf("read of a held-back write = %q, want Z", got[0])
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	crashed := filepath.Join(dir, "crashed.db")
	crashCopy(t, path, crashed)

	r, err := OpenDisk(crashed)
	if err != nil {
		t.Fatalf("open crashed copy: %v", err)
	}
	defer r.Close()
	if r.Size() != 4*PageSize {
		t.Fatalf("size after rollback = %d, want %d", r.Size(), 4*PageSize)
	}
	for p := int64(0); p < 4; p++ {
		if got := readPageAt(t, r, p); !bytes.Equal(got, journalTestPage('a'+byte(p))) {
			t.Fatalf("page %d after rollback starts with %q, want %q", p, got[0], 'a'+byte(p))
		}
	}
	if st, err := os.Stat(crashed + "-journal"); err != nil || st.Size() != 0 {
		t.Fatalf("journal after recovery: %v, size %v; want emptied", err, st)
	}

	// A committed epoch is not rolled back.
	if err := d.CommitJournal(); err != nil {
		t.Fatal(err)
	}
	committed := filepath.Join(dir, "committed.db")
	crashCopy(t, path, committed)
	c, err := OpenDisk(committed)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := readPageAt(t, c, 2); got[0] != 'Z' {
		t.Fatalf("committed page 2 = %q, want Z", got[0])
	}
}

func TestJournalIgnoresTornTailAndRestoresTruncation(t *testing.T) {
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
	if err := d.Truncate(PageSize); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(journalTestPage('Q'), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	crashed := filepath.Join(dir, "crashed.db")
	crashCopy(t, path, crashed)
	// A torn final record (never fsynced, so its write never happened) is
	// ignored rather than failing recovery.
	f, err := os.OpenFile(crashed+"-journal", os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3, 4, 5, 6, 7}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	r, err := OpenDisk(crashed)
	if err != nil {
		t.Fatalf("open crashed copy: %v", err)
	}
	defer r.Close()
	for p := int64(0); p < 3; p++ {
		if got := readPageAt(t, r, p); !bytes.Equal(got, journalTestPage('a'+byte(p))) {
			t.Fatalf("page %d after rollback starts with %q, want %q", p, got[0], 'a'+byte(p))
		}
	}
}

func TestNewDatabaseDiscardsStaleJournal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "j.db")
	d, err := OpenDisk(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(journalTestPage('a'), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.CommitJournal(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(journalTestPage('b'), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	stale, err := os.ReadFile(path + "-journal")
	if err != nil || len(stale) == 0 {
		t.Fatalf("expected a non-empty journal: %v", err)
	}
	_ = d.Close()

	// The database is deleted but its journal is left behind; a new database
	// at the same path must not have the old journal applied to it.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	n, err := OpenDisk(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.WriteAt(journalTestPage('n'), 0); err != nil {
		t.Fatal(err)
	}
	if err := n.CommitJournal(); err != nil {
		t.Fatal(err)
	}
	_ = n.Close()
	r, err := OpenDisk(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got := readPageAt(t, r, 0); got[0] != 'n' {
		t.Fatalf("page 0 = %q, want n (stale journal applied?)", got[0])
	}
}

func TestJournalEmptyWriteBeyondEnd(t *testing.T) {
	d, err := OpenDisk(filepath.Join(t.TempDir(), "empty.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.WriteAt([]byte("ab"), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.CommitJournal(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt([]byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(nil, 9); err != nil {
		t.Fatal(err)
	}
	if err := d.CommitJournal(); err != nil {
		t.Fatal(err)
	}
	if got := d.Size(); got != 2 {
		t.Fatalf("size after empty write = %d, want 2", got)
	}
}
