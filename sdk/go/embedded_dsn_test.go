package cobaltdb

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBareDSNIsTheDatabasePath: a DSN that is just a path used to be
// ignored, so sql.Open("cobaltdb", "/data/app.db") silently created and used
// ./cobaltdb in the working directory instead.
func TestBareDSNIsTheDatabasePath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.db")
	db, err := sql.Open("cobaltdb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("database not created at the DSN path: %v", err)
	}
	if _, err := os.Stat("cobaltdb"); err == nil {
		t.Fatal("a ./cobaltdb file was created instead of using the DSN path")
	}
}

// TestFileDSNNamesTheDatabase: the documented file:PATH?cache=N form was
// parsed as key=value pairs, so the path was dropped and ./cobaltdb opened.
func TestFileDSNNamesTheDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mydb.cb")
	cfg, err := ParseDSN("file://" + path + "?cache=2048")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database != path || cfg.CacheSize != 2048 {
		t.Fatalf("file DSN parsed to database=%q cache=%d", cfg.Database, cfg.CacheSize)
	}
	if _, err := ParseDSN("file://" + path + "?bogus=1"); err == nil {
		t.Fatal("an unknown file: option was accepted")
	}
	db, err := sql.Open("cobaltdb", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("database not created at the file: path: %v", err)
	}
}

// TestRemoteSettingsAreRejected: host, port, credentials and TLS settings
// were parsed and then silently ignored — the SDK opened a local file named
// after the database while the caller believed it was talking to a server.
func TestRemoteSettingsAreRejected(t *testing.T) {
	dir := t.TempDir()
	local := filepath.Join(dir, "x.db")
	for _, dsn := range []string{
		"host=db.example.com database=" + local,
		"port=15200 database=" + local,
		"user=app password=secret database=" + local,
		"sslmode=verify-full database=" + local,
		"cobaltdb://app:secret@db.example.com:4200/" + strings.TrimPrefix(local, "/"),
	} {
		db, err := sql.Open("cobaltdb", dsn)
		if err == nil {
			err = db.Ping()
			db.Close()
		}
		if !errors.Is(err, ErrRemoteNotSupported) {
			t.Errorf("DSN %q: got %v, want ErrRemoteNotSupported", dsn, err)
		}
	}
	if _, err := os.Stat(local); err == nil {
		t.Fatal("a rejected DSN still created the local database")
	}

	// The defaults are accepted.
	db, err := sql.Open("cobaltdb", "host=localhost port=4200 sslmode=prefer database="+local)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Fatalf("default network settings rejected: %v", err)
	}
}
