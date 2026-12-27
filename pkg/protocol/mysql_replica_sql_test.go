package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestMySQLReplicaSQLChangeStartShowStop(t *testing.T) {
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
	ddl := `CREATE TABLE ledger (id INT PRIMARY KEY, memo VARCHAR(64))`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("primary CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}
	if _, err := primary.Exec(ctx, `INSERT INTO ledger VALUES (1, 'initial')`); err != nil {
		t.Fatalf("primary INSERT 1: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 1: %v", err)
	}

	primarySrv := NewMySQLServer(primary, "8.4.6-CobaltDB")
	primarySrv.SetBinlogDir(binlogDir)
	primarySrv.SetBinlogWriter(bw)
	if err := primarySrv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("primary Listen: %v", err)
	}
	defer func() { _ = primarySrv.Close() }()

	replica, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()

	replicaSrv := NewMySQLServer(replica, "8.4.6-CobaltDB")
	if err := replicaSrv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("replica Listen: %v", err)
	}
	defer func() { _ = replicaSrv.Close() }()

	dsn := fmt.Sprintf("root@tcp(%s)/app?tls=false", replicaSrv.Addr().String())
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	_, portStr, err := net.SplitHostPort(primarySrv.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	changeSQL := fmt.Sprintf(
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=%s, SOURCE_USER='root', SOURCE_AUTO_POSITION=1",
		portStr,
	)
	if _, err := db.ExecContext(ctx, changeSQL); err != nil {
		t.Fatalf("CHANGE REPLICATION SOURCE TO: %v", err)
	}
	if _, err := db.ExecContext(ctx, "START REPLICA"); err != nil {
		t.Fatalf("START REPLICA: %v", err)
	}

	// Verify SHOW REPLICA STATUS reports running IO/SQL threads and non-empty GTIDs.
	var srcHost, srcUser, ioRun, sqlRun, execGTID, lastErr string
	var srcPort, autoPos int
	if err := db.QueryRowContext(ctx, "SHOW REPLICA STATUS").Scan(
		&srcHost, &srcUser, &srcPort, &ioRun, &sqlRun, &execGTID, &autoPos, &lastErr,
	); err != nil {
		t.Fatalf("SHOW REPLICA STATUS: %v", err)
	}
	if srcHost != "127.0.0.1" || ioRun != "Yes" || sqlRun != "Yes" || autoPos != 1 || execGTID == "" || lastErr != "" {
		t.Fatalf("unexpected SHOW REPLICA STATUS: host=%q user=%q port=%d io=%q sql=%q gtid=%q auto=%d err=%q",
			srcHost, srcUser, srcPort, ioRun, sqlRun, execGTID, autoPos, lastErr)
	}

	// Verify initial row replicated immediately.
	var memo string
	if err := db.QueryRowContext(ctx, "SELECT memo FROM ledger WHERE id = 1").Scan(&memo); err != nil {
		t.Fatalf("SELECT id=1 on replica: %v", err)
	}
	if memo != "initial" {
		t.Fatalf("replica memo = %q, want %q", memo, "initial")
	}

	// Write a second row on primary and verify background replica loop pulls it.
	if _, err := primary.Exec(ctx, `INSERT INTO ledger VALUES (2, 'streamed')`); err != nil {
		t.Fatalf("primary INSERT 2: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 2: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := db.QueryRowContext(ctx, "SELECT memo FROM ledger WHERE id = 2").Scan(&memo); err == nil && memo == "streamed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for background replica sync of row 2")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// STOP REPLICA + SHOW REPLICA STATUS + RESET REPLICA ALL.
	if _, err := db.ExecContext(ctx, "STOP REPLICA"); err != nil {
		t.Fatalf("STOP REPLICA: %v", err)
	}
	if err := db.QueryRowContext(ctx, "SHOW REPLICA STATUS").Scan(
		&srcHost, &srcUser, &srcPort, &ioRun, &sqlRun, &execGTID, &autoPos, &lastErr,
	); err != nil {
		t.Fatalf("SHOW REPLICA STATUS after STOP: %v", err)
	}
	if ioRun != "No" || sqlRun != "No" {
		t.Fatalf("expected IO/SQL running = No after STOP, got %q/%q", ioRun, sqlRun)
	}
	if _, err := db.ExecContext(ctx, "RESET REPLICA ALL"); err != nil {
		t.Fatalf("RESET REPLICA ALL: %v", err)
	}
}
