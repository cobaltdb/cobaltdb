package engine

import (
	"context"
	"testing"
)

func TestDefaultTransactionIsolationRepeatableRead(t *testing.T) {
	db, err := Open(":memory:", &Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctxA := WithSession(context.Background(), NewSession())

	var iso string
	if err := db.QueryRow(ctxA, "SELECT @@transaction_isolation").Scan(&iso); err != nil {
		t.Fatalf("SELECT @@transaction_isolation: %v", err)
	}
	if iso != "REPEATABLE-READ" {
		t.Fatalf("default @@transaction_isolation = %q, want %q", iso, "REPEATABLE-READ")
	}

	if _, err := db.Exec(ctxA, "CREATE TABLE rr_probe (id INT PRIMARY KEY, label VARCHAR(20))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctxA, "INSERT INTO rr_probe VALUES (1, 'one'), (2, 'two')"); err != nil {
		t.Fatal(err)
	}

	runOnOtherConn := func(sql string) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			ctxB := WithSession(context.Background(), NewSession())
			_, err := db.Exec(ctxB, sql)
			done <- err
		}()
		if err := <-done; err != nil {
			t.Fatalf("conn B %q: %v", sql, err)
		}
	}

	// Plain START TRANSACTION under default REPEATABLE-READ pins its read view on first read.
	if _, err := db.Exec(ctxA, "START TRANSACTION"); err != nil {
		t.Fatal(err)
	}
	var label string
	if err := db.QueryRow(ctxA, "SELECT label FROM rr_probe WHERE id = 1").Scan(&label); err != nil {
		t.Fatal(err)
	}
	if label != "one" {
		t.Fatalf("initial read = %q, want %q", label, "one")
	}

	runOnOtherConn("UPDATE rr_probe SET label = 'changed' WHERE id = 1")

	if err := db.QueryRow(ctxA, "SELECT label FROM rr_probe WHERE id = 1").Scan(&label); err != nil {
		t.Fatal(err)
	}
	if label != "one" {
		t.Fatalf("repeat read inside REPEATABLE-READ txn = %q, want %q", label, "one")
	}

	if _, err := db.Exec(ctxA, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctxA, "SELECT label FROM rr_probe WHERE id = 1").Scan(&label); err != nil {
		t.Fatal(err)
	}
	if label != "changed" {
		t.Fatalf("read after COMMIT = %q, want %q", label, "changed")
	}

	// Opting into READ-COMMITTED observes concurrent committed updates within the transaction.
	if _, err := db.Exec(ctxA, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctxA, "START TRANSACTION"); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctxA, "SELECT label FROM rr_probe WHERE id = 1").Scan(&label); err != nil {
		t.Fatal(err)
	}
	runOnOtherConn("UPDATE rr_probe SET label = 'rc_seen' WHERE id = 1")
	if err := db.QueryRow(ctxA, "SELECT label FROM rr_probe WHERE id = 1").Scan(&label); err != nil {
		t.Fatal(err)
	}
	if label != "rc_seen" {
		t.Fatalf("repeat read inside READ-COMMITTED txn = %q, want %q", label, "rc_seen")
	}
	if _, err := db.Exec(ctxA, "COMMIT"); err != nil {
		t.Fatal(err)
	}
}
