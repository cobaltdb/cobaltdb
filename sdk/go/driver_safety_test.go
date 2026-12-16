package cobaltdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestDatabaseSQL_ContextCancelRollsBackCrossGoroutine(t *testing.T) {
	db, err := sql.Open("cobaltdb", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.Exec("INSERT INTO items VALUES (1, 'ephemeral')"); err != nil {
		t.Fatalf("tx insert: %v", err)
	}

	// Cancel context: database/sql's awaitDone goroutine calls driver.Tx.Rollback()
	// on a DIFFERENT goroutine than the one that called BeginTx.
	cancel()
	// Give database/sql's awaitDone goroutine a moment to complete rollback.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := tx.Commit(); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected cancelled tx.Commit to fail")
		}
		time.Sleep(5 * time.Millisecond)
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM items").Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after cross-goroutine ctx-cancel rollback, got %d", count)
	}

	// Subsequent transactions must work cleanly (no leaked txn/lock state).
	if _, err := db.Exec("INSERT INTO items VALUES (1, 'committed')"); err != nil {
		t.Fatalf("subsequent insert failed (leaked lock?): %v", err)
	}
}

func TestDatabaseSQL_TwoTxSameGoroutineAndReadOnly(t *testing.T) {
	db, err := sql.Open("cobaltdb", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(4)

	if _, err := db.Exec("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}

	// Open two independent transactions from the SAME goroutine.
	tx1, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx 1: %v", err)
	}
	tx2, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx 2: %v", err)
	}

	if _, err := tx1.Exec("INSERT INTO kv VALUES (1, 'one')"); err != nil {
		t.Fatalf("tx1 insert: %v", err)
	}
	if _, err := tx2.Exec("INSERT INTO kv VALUES (2, 'two')"); err != nil {
		t.Fatalf("tx2 insert: %v", err)
	}

	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2 rollback: %v", err)
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM kv").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 committed row (tx1 only), got %d", count)
	}

	// Read-only transaction must allow SELECT and reject INSERT.
	roTx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly: %v", err)
	}
	defer func() { _ = roTx.Rollback() }()

	if err := roTx.QueryRow("SELECT COUNT(*) FROM kv").Scan(&count); err != nil {
		t.Fatalf("roTx select: %v", err)
	}
	if _, err := roTx.Exec("INSERT INTO kv VALUES (3, 'nope')"); err == nil {
		t.Fatal("expected read-only transaction to reject INSERT")
	}
}

func TestDatabaseSQL_InMemorySurvivesIdlePoolEviction(t *testing.T) {
	db, err := sql.Open("cobaltdb", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	// Zero idle conns forces database/sql to close every connection immediately after use.
	db.SetMaxIdleConns(0)

	if _, err := db.Exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec("INSERT INTO notes VALUES (1, 'survives idle eviction')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var body string
	if err := db.QueryRow("SELECT body FROM notes WHERE id = 1").Scan(&body); err != nil {
		t.Fatalf("select after idle eviction failed (in-memory DB wiped?): %v", err)
	}
	if body != "survives idle eviction" {
		t.Fatalf("got %q, want %q", body, "survives idle eviction")
	}
}

func TestDatabaseSQL_DriverInterfacesIsolationAndReadOnly(t *testing.T) {
	// Compile-time assertions for standard database/sql/driver optional interfaces.
	var (
		_ driver.Pinger                 = (*conn)(nil)
		_ driver.Validator              = (*conn)(nil)
		_ driver.SessionResetter        = (*conn)(nil)
		_ driver.NamedValueChecker      = (*conn)(nil)
		_ driver.RowsColumnTypeScanType = (*driverRows)(nil)
		_ driver.Valuer                 = NullString{}
		_ driver.Valuer                 = NullTime{}
	)

	dbPath := filepath.Join(t.TempDir(), "app.db")
	db, err := sql.Open("cobaltdb", "file:"+dbPath+"?cache=512&sync=full")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	if _, err := db.Exec("CREATE TABLE events (id INTEGER PRIMARY KEY, count INTEGER, score REAL, created TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	now := time.Date(2026, 12, 12, 20, 30, 0, 0, time.UTC)
	if _, err := db.Exec("INSERT INTO events VALUES (?, ?, ?, ?)", int32(1), uint64(42), float32(2.5), now); err != nil {
		t.Fatalf("insert with NamedValueChecker types: %v", err)
	}

	// Verify ColumnTypeScanType and NullTime SQL datetime scanning.
	rows, err := db.Query("SELECT id, score, created FROM events WHERE id = 1")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatalf("ColumnTypes: %v", err)
	}
	if colTypes[0].ScanType() != reflect.TypeOf(int64(0)) {
		t.Fatalf("id ScanType = %v, want int64", colTypes[0].ScanType())
	}
	if colTypes[1].ScanType() != reflect.TypeOf(float64(0)) {
		t.Fatalf("score ScanType = %v, want float64", colTypes[1].ScanType())
	}
	if !rows.Next() {
		t.Fatal("expected 1 row")
	}
	var (
		id      int64
		score   float64
		created NullTime
	)
	if err := rows.Scan(&id, &score, &created); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	_ = rows.Close()
	if !created.Valid || !created.Time.Equal(now) {
		t.Fatalf("NullTime = %+v, want %v", created, now)
	}

	// Verify sql.LevelRepeatableRead provides a consistent MVCC snapshot.
	rrTx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx RepeatableRead: %v", err)
	}
	var before int64
	if err := rrTx.QueryRow("SELECT count FROM events WHERE id = 1").Scan(&before); err != nil {
		t.Fatalf("rrTx initial read: %v", err)
	}
	if _, err := db.Exec("UPDATE events SET count = 99 WHERE id = 1"); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}
	var during int64
	if err := rrTx.QueryRow("SELECT count FROM events WHERE id = 1").Scan(&during); err != nil {
		t.Fatalf("rrTx second read: %v", err)
	}
	if err := rrTx.Commit(); err != nil {
		t.Fatalf("rrTx Commit: %v", err)
	}
	if before != 42 || during != 42 {
		t.Fatalf("RepeatableRead snapshot broken: before=%d during=%d, want 42/42", before, during)
	}

	// Verify unsupported isolation level (Serializable) is rejected explicitly.
	if _, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable}); err == nil {
		t.Fatal("expected LevelSerializable to return an error")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen the persisted database strictly read-only via file:?readonly=true.
	roDB, err := sql.Open("cobaltdb", "file:"+dbPath+"?readonly=true")
	if err != nil {
		t.Fatalf("sql.Open readonly: %v", err)
	}
	defer func() { _ = roDB.Close() }()

	var got int64
	if err := roDB.QueryRow("SELECT count FROM events WHERE id = 1").Scan(&got); err != nil {
		t.Fatalf("readonly SELECT: %v", err)
	}
	if got != 99 {
		t.Fatalf("readonly SELECT got %d, want 99", got)
	}
	if _, err := roDB.Exec("INSERT INTO events VALUES (2, 1, 1.0, '2026-01-01')"); err == nil {
		t.Fatal("expected readonly database to reject INSERT")
	}

	// Opening a non-existent file in readonly mode must fail without creating it.
	missingPath := filepath.Join(t.TempDir(), "does-not-exist.db")
	missingDB, err := sql.Open("cobaltdb", "file:"+missingPath+"?readonly=true")
	if err != nil {
		t.Fatalf("sql.Open missing: %v", err)
	}
	defer func() { _ = missingDB.Close() }()
	if err := missingDB.Ping(); err == nil {
		t.Fatal("expected readonly open on missing DB file to fail")
	}
}

func TestParseDSNPITRAndWALOptions(t *testing.T) {
	cfg, err := ParseDSN("file:/tmp/app.db?cache=2048&sync=full&readonly=true&wal=false&recover_max_lsn=42&recover_until=2026-12-13T00:00:00Z&wal_archive_dir=/tmp/wal_arch&recover_wal_archive_dir=/tmp/wal_rec")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.Database != "/tmp/app.db" || cfg.CacheSize != 2048 || cfg.SyncMode != "full" || !cfg.ReadOnly {
		t.Fatalf("unexpected basic fields: %+v", cfg)
	}
	if cfg.WALEnabled == nil || *cfg.WALEnabled {
		t.Fatalf("expected WALEnabled=false, got %v", cfg.WALEnabled)
	}
	if cfg.RecoverMaxLSN != 42 {
		t.Fatalf("RecoverMaxLSN = %d, want 42", cfg.RecoverMaxLSN)
	}
	if cfg.RecoverUntilTime.UTC().Format(time.RFC3339) != "2026-12-13T00:00:00Z" {
		t.Fatalf("RecoverUntilTime = %v, want 2026-12-13T00:00:00Z", cfg.RecoverUntilTime)
	}
	if cfg.WALArchiveDir != "/tmp/wal_arch" || cfg.RecoverWALArchiveDir != "/tmp/wal_rec" {
		t.Fatalf("archive dirs = (%q, %q), want (/tmp/wal_arch, /tmp/wal_rec)", cfg.WALArchiveDir, cfg.RecoverWALArchiveDir)
	}

	for _, bad := range []string{
		"file:/tmp/app.db?wal=maybe",
		"file:/tmp/app.db?recover_max_lsn=-1",
		"file:/tmp/app.db?recover_until=not-a-time",
	} {
		if _, err := ParseDSN(bad); err == nil {
			t.Errorf("expected ParseDSN(%q) to fail", bad)
		}
	}
}

func TestDBWithTxCommitRollbackAndPanic(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database = ":memory:"
	db, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE ledger (id INT PRIMARY KEY, val INT)"); err != nil {
		t.Fatalf("create: %v", err)
	}

	// 1. Commit path.
	if err := db.WithTx(ctx, func(tx *engine.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO ledger VALUES (1, 100)")
		return err
	}); err != nil {
		t.Fatalf("WithTx commit: %v", err)
	}

	// 2. Error rollback path.
	sentinel := errors.New("abort")
	err = db.WithTx(ctx, func(tx *engine.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO ledger VALUES (2, 200)"); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("WithTx error = %v, want sentinel", err)
	}

	// 3. Panic rollback + re-panic path.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected WithTx to re-panic")
			}
		}()
		_ = db.WithTx(ctx, func(tx *engine.Tx) error {
			_, _ = tx.Exec(ctx, "INSERT INTO ledger VALUES (3, 300)")
			panic("boom")
		})
	}()

	var count int64
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM ledger").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("ledger count = %d, want 1 (only committed row)", count)
	}
}
