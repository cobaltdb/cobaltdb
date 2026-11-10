package protocol

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

// startDrainTestServer serves an in-memory database on a loopback port.
func startDrainTestServer(t *testing.T) (*MySQLServer, *sql.DB) {
	t.Helper()
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = edb.Close() })
	srv := NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	db, err := sql.Open("mysql", "app@tcp("+srv.listener.Addr().String()+")/?timeout=3s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return srv, db
}

// Stopping the server waited the whole drain timeout (10 s) even with no
// work, so `docker stop` killed it first. Drain closes idle connections at
// once and waits only for a running command, whose result the client
// still gets.
func TestMySQLDrainWaitsOnlyForRunningCommands(t *testing.T) {
	srv, db := startDrainTestServer(t)
	ctx := context.Background()
	idle, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := idle.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	busy, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		var v int
		result <- busy.QueryRowContext(ctx, "SELECT SLEEP(1)").Scan(&v)
	}()
	time.Sleep(200 * time.Millisecond)

	drainCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	if err := srv.Drain(drainCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Drain took %v", elapsed)
	}
	if err := <-result; err != nil {
		t.Fatalf("the running statement failed: %v", err)
	}
	if err := idle.PingContext(ctx); err == nil {
		t.Fatal("idle connection still open after Drain")
	}

	// An idle server drains at once.
	srv2, db2 := startDrainTestServer(t)
	if err := db2.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	if err := srv2.Drain(drainCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("idle Drain took %v", elapsed)
	}
}

// A statement still running when the drain times out is canceled by
// Close, which no longer waits for it.
func TestMySQLCloseCancelsRunningStatement(t *testing.T) {
	srv, db := startDrainTestServer(t)
	ctx := context.Background()
	result := make(chan error, 1)
	go func() {
		var v int
		result <- db.QueryRowContext(ctx, "SELECT SLEEP(20)").Scan(&v)
	}()
	time.Sleep(200 * time.Millisecond)
	drainCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := srv.Drain(drainCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain: %v, want deadline exceeded", err)
	}
	start := time.Now()
	_ = srv.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Close took %v", elapsed)
	}
	select {
	case <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("the statement did not end")
	}
}
