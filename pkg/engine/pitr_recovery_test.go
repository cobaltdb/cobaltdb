package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func copyFileForPITRTest(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatalf("open %s: %v", src, err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatalf("create %s: %v", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("close %s: %v", dst, err)
	}
}

func TestEnginePITRRecoverMaxLSNExcludesLaterCommits(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "prod.db")
	bkpDir := filepath.Join(dir, "backups")

	opts := EmbeddedOptions()
	opts.CoreStorage.WALEnabled = BoolPtr(true)
	opts.CoreStorage.SyncMode = SyncFull
	opts.Backup.Dir = bkpDir
	opts.Backup.CompressionLevel = 0

	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	if _, err := db.Exec(ctx, "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (1, 100)"); err != nil {
		t.Fatalf("insert 1: %v", err)
	}

	// Take a consistent hot backup at this baseline.
	bkp, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Commit good transaction AFTER the backup and record its LSN.
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (2, 250)"); err != nil {
		t.Fatalf("insert 2: %v", err)
	}
	goodLSN := db.GetCurrentLSN()
	if goodLSN == 0 {
		t.Fatal("expected non-zero WAL LSN after insert 2")
	}

	// Commit accidental bad transaction AFTER goodLSN.
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (3, 99999)"); err != nil {
		t.Fatalf("insert 3 (accidental): %v", err)
	}

	// Snapshot the live WAL BEFORE Close() checkpoints and truncates it
	// (simulating an archived WAL segment captured right after the incident).
	archivedWAL := filepath.Join(dir, "archived.wal")
	copyFileForPITRTest(t, dbPath+".wal", archivedWAL)

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restore backup + archived WAL into a fresh path, then open with RecoverMaxLSN = goodLSN.
	pitrPath := filepath.Join(dir, "pitr.db")
	if err := db.backupMgr.RestoreWithWAL(ctx, bkp.ID, pitrPath, archivedWAL); err != nil {
		t.Fatalf("RestoreWithWAL: %v", err)
	}

	pitrOpts := EmbeddedOptions()
	pitrOpts.CoreStorage.WALEnabled = BoolPtr(true)
	pitrOpts.CoreStorage.RecoverMaxLSN = goodLSN
	pitrDB, err := Open(pitrPath, pitrOpts)
	if err != nil {
		t.Fatalf("Open PITR DB: %v", err)
	}
	defer func() { _ = pitrDB.Close() }()

	var count, sum int64
	if err := pitrDB.QueryRow(ctx, "SELECT COUNT(*), SUM(amount) FROM ledger").Scan(&count, &sum); err != nil {
		t.Fatalf("query recovered ledger: %v", err)
	}
	if count != 2 || sum != 350 {
		t.Fatalf("PITR ledger = (count=%d, sum=%d), want (count=2, sum=350)", count, sum)
	}
}

func TestEngineReadOnlyOnChmod0444AndConcurrentReaders(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "immutable.db")

	opts := EmbeddedOptions()
	opts.CoreStorage.WALEnabled = BoolPtr(true)
	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO docs VALUES (1, 'immutable-record')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Remove write permissions at OS level on BOTH the data file and its
	// empty checkpointed .wal file to simulate a real :ro volume mount.
	if err := os.Chmod(dbPath, 0444); err != nil {
		t.Fatalf("Chmod 0444 db: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dbPath, 0600) })
	if _, err := os.Stat(dbPath + ".wal"); err == nil {
		if err := os.Chmod(dbPath+".wal", 0444); err != nil {
			t.Fatalf("Chmod 0444 wal: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(dbPath+".wal", 0600) })
	}

	roOpts := EmbeddedOptions()
	roOpts.CoreStorage.ReadOnly = true

	ro1, err := Open(dbPath, roOpts)
	if err != nil {
		t.Fatalf("Open ReadOnly #1 on 0444 file: %v", err)
	}
	defer func() { _ = ro1.Close() }()

	ro2, err := Open(dbPath, roOpts)
	if err != nil {
		t.Fatalf("Open ReadOnly #2 concurrent reader: %v", err)
	}
	defer func() { _ = ro2.Close() }()

	for i, rdb := range []*DB{ro1, ro2} {
		var body string
		if err := rdb.QueryRow(ctx, "SELECT body FROM docs WHERE id = 1").Scan(&body); err != nil {
			t.Fatalf("reader %d SELECT: %v", i+1, err)
		}
		if body != "immutable-record" {
			t.Fatalf("reader %d body = %q, want immutable-record", i+1, body)
		}
		if _, err := rdb.Exec(ctx, "INSERT INTO docs VALUES (2, 'blocked')"); !errors.Is(err, ErrReadOnlyDatabase) {
			t.Fatalf("reader %d INSERT err = %v, want ErrReadOnlyDatabase", i+1, err)
		}
	}

	// Verify ReadOnly open refuses a database with a non-empty uncheckpointed WAL.
	_ = ro1.Close()
	_ = ro2.Close()
	if err := os.Chmod(dbPath+".wal", 0600); err != nil && !os.IsNotExist(err) {
		t.Fatalf("Chmod 0600 wal: %v", err)
	}
	if err := os.WriteFile(dbPath+".wal", []byte("uncheckpointed-wal-bytes"), 0600); err != nil {
		t.Fatalf("WriteFile non-empty wal: %v", err)
	}
	if _, err := Open(dbPath, roOpts); !errors.Is(err, ErrReadOnlyDatabase) {
		t.Fatalf("Open ReadOnly with non-empty WAL = %v, want ErrReadOnlyDatabase", err)
	}
}

func TestEngineEncryptedBackupConfigEndToEnd(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "encbkp.db")
	bkpDir := filepath.Join(dir, "backups")
	keyFile := filepath.Join(dir, "backup.key")
	if err := os.WriteFile(keyFile, bytes.Repeat([]byte{0x42}, 32), 0600); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}

	opts := EmbeddedOptions()
	opts.Backup.Dir = bkpDir
	opts.Backup.Encrypt = true
	opts.Backup.KeyFile = keyFile

	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE secrets (id INTEGER PRIMARY KEY, val TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO secrets VALUES (1, 'CONFIDENTIAL-PAYLOAD-XYZ')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	bkp, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if !bkp.Encrypted || !strings.HasSuffix(bkp.Destination, ".enc") {
		t.Fatalf("expected encrypted backup, got Encrypted=%v Destination=%q", bkp.Encrypted, bkp.Destination)
	}
	raw, err := os.ReadFile(bkp.Destination)
	if err != nil {
		t.Fatalf("ReadFile backup: %v", err)
	}
	if bytes.Contains(raw, []byte("CONFIDENTIAL-PAYLOAD-XYZ")) {
		t.Fatal("plaintext leaked into encrypted engine backup")
	}
}

func TestEngineEncryptedReadOnlyOnChmod0444AllFiles(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "enc_ro.db")
	key := bytes.Repeat([]byte{0x77}, 32)

	opts := EmbeddedOptions()
	opts.CoreStorage.WALEnabled = BoolPtr(true)
	opts.Security.EncryptionKey = key
	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open encrypted: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE vault (id INTEGER PRIMARY KEY, secret TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO vault VALUES (1, 'encrypted-ro-ok')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Mark DB, salt sidecar, and checkpointed WAL strictly read-only (0444).
	for _, p := range []string{dbPath, dbPath + ".salt", dbPath + ".wal"} {
		if _, err := os.Stat(p); err == nil {
			if err := os.Chmod(p, 0444); err != nil {
				t.Fatalf("Chmod 0444 %s: %v", p, err)
			}
			pathCopy := p
			t.Cleanup(func() { _ = os.Chmod(pathCopy, 0600) })
		}
	}

	roOpts := EmbeddedOptions()
	roOpts.CoreStorage.ReadOnly = true
	roOpts.Security.EncryptionKey = key
	roDB, err := Open(dbPath, roOpts)
	if err != nil {
		t.Fatalf("Open encrypted ReadOnly on 0444 files: %v", err)
	}
	defer func() { _ = roDB.Close() }()

	var secret string
	if err := roDB.QueryRow(ctx, "SELECT secret FROM vault WHERE id = 1").Scan(&secret); err != nil {
		t.Fatalf("encrypted ReadOnly SELECT: %v", err)
	}
	if secret != "encrypted-ro-ok" {
		t.Fatalf("secret = %q, want encrypted-ro-ok", secret)
	}
}

func TestSelectIntoOutfileBlockedInReadOnlyModeAndStreamsCleanly(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "outfile.db")
	outDir := filepath.Join(dir, "exports")
	if err := os.MkdirAll(outDir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	opts := EmbeddedOptions()
	opts.Security.FDWAllowedDirs = []string{outDir}
	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, note TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO items VALUES (1, 'hello\tworld'), (2, NULL)"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Normal writable mode: streaming SELECT ... INTO OUTFILE escapes tabs and NULLs.
	outFile := filepath.Join(outDir, "items.tsv")
	if _, err := db.Exec(ctx, "SELECT id, note INTO OUTFILE '"+outFile+"' FROM items ORDER BY id"); err != nil {
		t.Fatalf("SELECT INTO OUTFILE: %v", err)
	}
	got, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("ReadFile outfile: %v", err)
	}
	want := "1\thello\\\tworld\n2\t\\N\n"
	if string(got) != want {
		t.Fatalf("outfile = %q, want %q", string(got), want)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// ReadOnly mode must refuse SELECT ... INTO OUTFILE even with FDWAllowedDirs set.
	roOpts := EmbeddedOptions()
	roOpts.CoreStorage.ReadOnly = true
	roOpts.Security.FDWAllowedDirs = []string{outDir}
	roDB, err := Open(dbPath, roOpts)
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = roDB.Close() }()

	blockedFile := filepath.Join(outDir, "blocked.tsv")
	if _, err := roDB.Exec(ctx, "SELECT id, note INTO OUTFILE '"+blockedFile+"' FROM items"); !errors.Is(err, ErrReadOnlyDatabase) {
		t.Fatalf("SELECT INTO OUTFILE in ReadOnly err = %v, want ErrReadOnlyDatabase", err)
	}
	if _, statErr := os.Stat(blockedFile); !os.IsNotExist(statErr) {
		t.Fatal("blocked outfile should not have been created")
	}
}

func TestEnginePITRRecoverUntilTimeExcludesLaterCommits(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "time_pitr.db")
	bkpDir := filepath.Join(dir, "backups")

	opts := EmbeddedOptions()
	opts.CoreStorage.WALEnabled = BoolPtr(true)
	opts.CoreStorage.SyncMode = SyncFull
	opts.Backup.Dir = bkpDir
	opts.Backup.CompressionLevel = 0

	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (1, 100)"); err != nil {
		t.Fatalf("insert 1: %v", err)
	}

	bkp, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Good commit before cutoff.
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (2, 250)"); err != nil {
		t.Fatalf("insert 2: %v", err)
	}
	cutoff := time.Now().UTC()
	time.Sleep(15 * time.Millisecond)

	// Accidental commit after cutoff.
	if _, err := db.Exec(ctx, "INSERT INTO ledger VALUES (3, 88888)"); err != nil {
		t.Fatalf("insert 3 (accidental): %v", err)
	}

	archivedWAL := filepath.Join(dir, "archived_time.wal")
	copyFileForPITRTest(t, dbPath+".wal", archivedWAL)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	pitrPath := filepath.Join(dir, "pitr_by_time.db")
	if err := db.backupMgr.RestoreWithWAL(ctx, bkp.ID, pitrPath, archivedWAL); err != nil {
		t.Fatalf("RestoreWithWAL: %v", err)
	}

	pitrOpts := EmbeddedOptions()
	pitrOpts.CoreStorage.WALEnabled = BoolPtr(true)
	pitrOpts.CoreStorage.RecoverUntilTime = cutoff
	pitrDB, err := Open(pitrPath, pitrOpts)
	if err != nil {
		t.Fatalf("Open PITR DB: %v", err)
	}
	defer func() { _ = pitrDB.Close() }()

	var count, sum int64
	if err := pitrDB.QueryRow(ctx, "SELECT COUNT(*), SUM(amount) FROM ledger").Scan(&count, &sum); err != nil {
		t.Fatalf("query recovered ledger: %v", err)
	}
	if count != 2 || sum != 350 {
		t.Fatalf("time PITR ledger = (count=%d, sum=%d), want (count=2, sum=350)", count, sum)
	}
}

func TestEngineMultiCheckpointWALArchivePITR(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	bkpDir := filepath.Join(dir, "backups")
	archiveDir := filepath.Join(dir, "wal_archive")

	opts := EmbeddedOptions()
	opts.CoreStorage.WALEnabled = BoolPtr(true)
	opts.CoreStorage.SyncMode = SyncFull
	opts.CoreStorage.WALArchiveDir = archiveDir
	opts.Backup.Dir = bkpDir
	opts.Backup.CompressionLevel = 0

	db, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	if _, err := db.Exec(ctx, "CREATE TABLE events (id INTEGER PRIMARY KEY, val INTEGER)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO events VALUES (1, 10)"); err != nil {
		t.Fatalf("insert 1: %v", err)
	}

	// Base backup contains only row 1.
	bkp, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Segment 1: row 2 + checkpoint
	if _, err := db.Exec(ctx, "INSERT INTO events VALUES (2, 20)"); err != nil {
		t.Fatalf("insert 2: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}

	// Segment 2: row 3 (record PITR LSN & timestamp) + checkpoint
	if _, err := db.Exec(ctx, "INSERT INTO events VALUES (3, 30)"); err != nil {
		t.Fatalf("insert 3: %v", err)
	}
	midLSN := db.GetCurrentLSN()
	midTime := time.Now().UTC()
	time.Sleep(15 * time.Millisecond)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	// Segment 3: row 4 (accidental write after midLSN/midTime) + checkpoint
	if _, err := db.Exec(ctx, "INSERT INTO events VALUES (4, 9999)"); err != nil {
		t.Fatalf("insert 4: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 3: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		t.Fatalf("ReadDir archive: %v", err)
	}
	var walCount int
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "wal_") && strings.HasSuffix(e.Name(), ".wal") {
			walCount++
		}
	}
	if walCount < 3 {
		t.Fatalf("expected at least 3 archived WAL segments across checkpoints, got %d", walCount)
	}

	checkRestore := func(name string, maxLSN uint64, maxTime time.Time, wantCount, wantSum int64) {
		t.Helper()
		dstPath := filepath.Join(dir, name+".db")
		if err := db.backupMgr.Restore(ctx, bkp.ID, dstPath); err != nil {
			t.Fatalf("Restore %s: %v", name, err)
		}
		ro := EmbeddedOptions()
		ro.CoreStorage.WALEnabled = BoolPtr(true)
		ro.CoreStorage.RecoverWALArchiveDir = archiveDir
		ro.CoreStorage.RecoverMaxLSN = maxLSN
		ro.CoreStorage.RecoverUntilTime = maxTime
		rdb, err := Open(dstPath, ro)
		if err != nil {
			t.Fatalf("Open %s: %v", name, err)
		}
		defer func() { _ = rdb.Close() }()

		var count, sum int64
		if err := rdb.QueryRow(ctx, "SELECT COUNT(*), SUM(val) FROM events").Scan(&count, &sum); err != nil {
			t.Fatalf("query %s: %v", name, err)
		}
		if count != wantCount || sum != wantSum {
			t.Fatalf("%s events = (count=%d, sum=%d), want (count=%d, sum=%d)", name, count, sum, wantCount, wantSum)
		}
	}

	// 1. Multi-segment LSN PITR stops after segment 2 (rows 1, 2, 3)
	checkRestore("pitr_lsn", midLSN, time.Time{}, 3, 60)
	// 2. Multi-segment wall-clock PITR stops at midTime (rows 1, 2, 3)
	checkRestore("pitr_time", 0, midTime, 3, 60)
	// 3. Full multi-segment archive replay (rows 1, 2, 3, 4)
	checkRestore("pitr_full", 0, time.Time{}, 4, 10059)
}
