package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A checkpoint held the flush lock for the whole tree flush, so every
// commit waited for it: 4 to 9 seconds per 2 million rows, every few
// minutes. It now holds it only to mark the WAL, flushes while commits go
// on, and keeps the records written after the mark. Commits made after the
// mark - also after the flush, so only the WAL has them - must survive a
// crash, and the WAL must still shrink.
func TestFuzzyCheckpointKeepsLaterCommits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fz.db")
	opts := DefaultOptions()
	opts.Maintenance.EnableAutoCheckpoint = false
	db, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE fz (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)",
		"CREATE INDEX fz_v ON fz(v)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2000; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO fz VALUES (?, ?, 0)", i, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	walSize := func() int64 {
		st, err := os.Stat(path + ".wal")
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	before := walSize()

	// A commit from another goroutine at each step must not wait for the
	// checkpoint (it would deadlock here if it did).
	write := func(sql string, args ...interface{}) {
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(ctx, sql, args...)
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("a commit waited for the checkpoint")
		}
	}
	checkpointHook = func(step string) {
		switch step {
		case "marked":
			write("UPDATE fz SET n = 1 WHERE id = 5")
			write("INSERT INTO fz VALUES (3001, 'during', 1)")
		case "flushed":
			write("UPDATE fz SET n = 2, v = 'after' WHERE id = 7")
			write("DELETE FROM fz WHERE id = 9")
			write("INSERT INTO fz VALUES (3002, 'after2', 2)")
		}
	}
	defer func() { checkpointHook = nil }()
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointHook = nil
	if after := walSize(); after >= before/2 {
		t.Fatalf("WAL %d bytes after the checkpoint, %d before: not cut", after, before)
	}

	// Crash: copy the files without closing.
	crash := filepath.Join(t.TempDir(), "crash.db")
	for _, suffix := range []string{"", ".wal", "-journal"} {
		b, err := os.ReadFile(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(crash+suffix, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	r, err := Open(crash, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	q := func(sql string) string {
		rows, err := r.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out string
		for rows.Next() {
			var a, b interface{}
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatal(err)
			}
			out += fmt.Sprintf("%v:%v ", a, b)
		}
		return out
	}
	for sql, want := range map[string]string{
		"SELECT id, n FROM fz WHERE id IN (5, 7, 9, 3001, 3002) ORDER BY id": "5:1 7:2 3001:1 3002:2 ",
		"SELECT COUNT(*), SUM(n) FROM fz":                                    "2001:6 ",
		"SELECT id, v FROM fz WHERE v = 'after'":                             "7:after ",
		"SELECT id, v FROM fz WHERE v = 'v7'":                                "",
		"SELECT id, v FROM fz WHERE v = 'after2'":                            "3002:after2 ",
	} {
		if got := q(sql); got != want {
			t.Errorf("after crash %s = %q, want %q", sql, got, want)
		}
	}
	res, err := r.Query(ctx, "CHECK TABLE fz")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	for res.Next() {
		var a, b, c, d interface{}
		if err := res.Scan(&a, &b, &c, &d); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(d) != "OK" {
			t.Errorf("CHECK TABLE: %v %v %v", b, c, d)
		}
	}
}
