package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
)

func TestApplyBinlogDirPrimaryToReplicaRoundTrip(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary.db")
	replicaPath := filepath.Join(dir, "replica.db")
	binlogDir := filepath.Join(dir, "binlog")

	primary, err := Open(primaryPath, nil)
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:        binlogDir,
		BaseName:   "binlog",
		ServerID:   1,
		ServerUUID: primary.ServerUUID(),
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	defer func() { _ = bw.Close() }()
	primary.SetBinlogWriter(bw)
	defer primary.SetBinlogWriter(nil)

	ctx := context.Background()
	ddl := `CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(64), price DOUBLE)`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("primary CREATE TABLE: %v", err)
	}
	primary.catalog.DiscardCommittedReplication()
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery DDL: %v", err)
	}

	dmls := []string{
		`INSERT INTO items VALUES (1, 'alpha', 10.5)`,
		`INSERT INTO items VALUES (2, 'beta', 20.25)`,
		`UPDATE items SET name = 'beta-v2', price = 25.0 WHERE id = 2`,
		`DELETE FROM items WHERE id = 1`,
	}
	for _, sql := range dmls {
		if _, err := primary.Exec(ctx, sql); err != nil {
			t.Fatalf("primary %q: %v", sql, err)
		}
		if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
			t.Fatalf("FlushCommittedBinlogRows(%q): %v", sql, err)
		}
	}

	replica, err := Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()

	executed, err := replica.ApplyBinlogDir(ctx, binlogDir, "binlog", nil)
	if err != nil {
		t.Fatalf("ApplyBinlogDir: %v", err)
	}

	var count int
	if err := replica.QueryRow(ctx, `SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("replica COUNT: %v", err)
	}
	if count != 1 {
		t.Fatalf("replica row count = %d, want 1", count)
	}

	var id int
	var name string
	var price float64
	if err := replica.QueryRow(ctx, `SELECT id, name, price FROM items WHERE id = 2`).Scan(&id, &name, &price); err != nil {
		t.Fatalf("replica SELECT id=2: %v", err)
	}
	if id != 2 || name != "beta-v2" || price != 25.0 {
		t.Fatalf("replica row = (%d, %q, %v), want (2, \"beta-v2\", 25)", id, name, price)
	}

	// Idempotent re-application with the returned GTID set must succeed with no duplicate errors.
	executed2, err := replica.ApplyBinlogDir(ctx, binlogDir, "binlog", executed)
	if err != nil {
		t.Fatalf("second ApplyBinlogDir: %v", err)
	}
	if executed2.String() != executed.String() {
		t.Fatalf("GTID set changed on idempotent replay: %q vs %q", executed2.String(), executed.String())
	}
}
