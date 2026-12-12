package protocol

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestMultiDBCreateCleansUpOrphanDirectoryOnOpenFailure(t *testing.T) {
	def, err := engine.Open(":memory:", engine.EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open def: %v", err)
	}
	defer func() { _ = def.Close() }()

	dir := t.TempDir()
	dbs, err := NewDatabases(def, dir, func(path string) (*engine.DB, error) {
		return nil, errors.New("simulated open failure")
	})
	if err != nil {
		t.Fatalf("NewDatabases: %v", err)
	}

	if err := dbs.Create("broken_db"); err == nil {
		t.Fatal("expected dbs.Create to fail")
	}
	if _, statErr := os.Stat(filepath.Join(dir, "broken_db")); !os.IsNotExist(statErr) {
		t.Fatalf("orphan directory remained after failed Create: %v", statErr)
	}
}

func TestMultiDBAlterDatabaseAuthorizesBeforeLookup(t *testing.T) {
	def, err := engine.Open(":memory:", engine.EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open def: %v", err)
	}
	defer func() { _ = def.Close() }()

	dir := t.TempDir()
	openCalled := false
	dbs, err := NewDatabases(def, dir, func(path string) (*engine.DB, error) {
		openCalled = true
		return engine.Open(path, engine.EmbeddedOptions())
	})
	if err != nil {
		t.Fatalf("NewDatabases: %v", err)
	}
	defer func() { _ = dbs.Close() }()

	// Seed an unmounted database file on disk.
	if err := os.MkdirAll(filepath.Join(dir, "secret_db"), 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "secret_db", databaseFile), []byte("stub"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("bob", "Strong-Pass1!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	srv := NewMySQLServer(def, "8.4.0-cobaltdb")
	srv.SetAuthenticator(a)
	srv.SetDatabases(dbs)

	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server:   srv,
		conn:     &captureConn{w: &wireBuf},
		username: "bob",
		database: "default",
		connID:   1,
	}
	c.resetSession()

	handled, err := c.handleDatabaseStatement(context.Background(), "ALTER DATABASE secret_db COLLATE utf8mb4_bin")
	if err != nil {
		t.Fatalf("handleDatabaseStatement error: %v", err)
	}
	if !handled {
		t.Fatal("expected ALTER DATABASE to be handled in multi-db mode")
	}
	if openCalled {
		t.Fatal("ALTER DATABASE opened target database on disk before checking user privilege")
	}
	if !bytes.Contains(wireBuf.Bytes(), []byte("Access denied")) {
		t.Fatalf("expected Access denied error, got %q", wireBuf.Bytes())
	}

	// Verify unauthorized user CANNOT CREATE DATABASE or DROP DATABASE either
	// (regression test for sendErrorPacket returning nil).
	wireBuf.Reset()
	handled, err = c.handleDatabaseStatement(context.Background(), "CREATE DATABASE unauthorized_db")
	if err != nil || !handled {
		t.Fatalf("CREATE DATABASE handled=%v err=%v", handled, err)
	}
	if !bytes.Contains(wireBuf.Bytes(), []byte("Access denied")) {
		t.Fatalf("expected Access denied on CREATE DATABASE, got %q", wireBuf.Bytes())
	}
	if _, statErr := os.Stat(filepath.Join(dir, "unauthorized_db")); !os.IsNotExist(statErr) {
		t.Fatal("authorization bypass: unauthorized user created unauthorized_db on disk")
	}

	wireBuf.Reset()
	handled, err = c.handleDatabaseStatement(context.Background(), "DROP DATABASE secret_db")
	if err != nil || !handled {
		t.Fatalf("DROP DATABASE handled=%v err=%v", handled, err)
	}
	if !bytes.Contains(wireBuf.Bytes(), []byte("Access denied")) {
		t.Fatalf("expected Access denied on DROP DATABASE, got %q", wireBuf.Bytes())
	}
	if _, statErr := os.Stat(filepath.Join(dir, "secret_db", databaseFile)); statErr != nil {
		t.Fatalf("authorization bypass: unauthorized user dropped secret_db: %v", statErr)
	}
}
