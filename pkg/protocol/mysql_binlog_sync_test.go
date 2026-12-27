package protocol

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestLiveTCPMySQLBinlogSyncPrimaryToReplica(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary.db")
	replicaPath := filepath.Join(dir, "replica.db")
	binlogDir := filepath.Join(dir, "binlog")

	primary, err := engine.Open(primaryPath, nil)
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
	ddl := `CREATE TABLE orders (id INT PRIMARY KEY, customer VARCHAR(64), total DOUBLE)`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("primary CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("shop", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery DDL: %v", err)
	}
	for _, sql := range []string{
		`INSERT INTO orders VALUES (1, 'alice', 49.5)`,
		`INSERT INTO orders VALUES (2, 'bob', 120.0)`,
		`UPDATE orders SET total = 150.25 WHERE id = 2`,
		`DELETE FROM orders WHERE id = 1`,
	} {
		if _, err := primary.Exec(ctx, sql); err != nil {
			t.Fatalf("primary %q: %v", sql, err)
		}
		if _, err := primary.FlushCommittedBinlogRows("shop"); err != nil {
			t.Fatalf("flush %q: %v", sql, err)
		}
	}

	srv := NewMySQLServer(primary, "8.4.6-CobaltDB")
	srv.SetBinlogDir(binlogDir)
	srv.SetBinlogWriter(bw)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	replica, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()

	syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	executed, err := replica.SyncFromMySQLSource(syncCtx, binlog.ReplicaClientConfig{
		Address:  srv.Addr().String(),
		Username: "root",
		ServerID: 2,
		Hostname: "replica-1",
	})
	if err != nil {
		t.Fatalf("SyncFromMySQLSource: %v", err)
	}
	if executed.String() == "" {
		t.Fatal("expected non-empty executed GTID set after live sync")
	}

	var count int
	if err := replica.QueryRow(ctx, `SELECT COUNT(*) FROM orders`).Scan(&count); err != nil {
		t.Fatalf("replica COUNT: %v", err)
	}
	if count != 1 {
		t.Fatalf("replica count = %d, want 1", count)
	}
	var id int
	var customer string
	var total float64
	if err := replica.QueryRow(ctx, `SELECT id, customer, total FROM orders WHERE id = 2`).Scan(&id, &customer, &total); err != nil {
		t.Fatalf("replica SELECT: %v", err)
	}
	if id != 2 || customer != "bob" || total != 150.25 {
		t.Fatalf("replica row = (%d, %q, %v), want (2, \"bob\", 150.25)", id, customer, total)
	}

	// Second live sync with executed GTIDs must skip all already-applied txns cleanly.
	executed2, err := replica.SyncFromMySQLSource(syncCtx, binlog.ReplicaClientConfig{
		Address:       srv.Addr().String(),
		Username:      "root",
		ServerID:      2,
		Hostname:      "replica-1",
		ExecutedGTIDs: executed,
	})
	if err != nil {
		t.Fatalf("second SyncFromMySQLSource: %v", err)
	}
	if executed2.String() != executed.String() {
		t.Fatalf("GTID set changed on second sync: %q vs %q", executed2.String(), executed.String())
	}
}
