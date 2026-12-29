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

func TestMySQLReplicaSQLPersistsAndResumesAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary.db")
	replicaPath := filepath.Join(dir, "replica.db")
	binlogDir := filepath.Join(dir, "binlog")
	statePath := filepath.Join(dir, "replica.json")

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
	ddl := `CREATE TABLE events (id INT PRIMARY KEY, note VARCHAR(64))`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("primary CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}
	if _, err := primary.Exec(ctx, `INSERT INTO events VALUES (1, 'before-restart')`); err != nil {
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

	_, portStr, err := net.SplitHostPort(primarySrv.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	// First replica lifecycle: configure + START REPLICA + clean shutdown.
	replica1, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica1: %v", err)
	}
	replicaSrv1 := NewMySQLServer(replica1, "8.4.6-CobaltDB")
	if err := replicaSrv1.SetReplicaStatePath(statePath); err != nil {
		t.Fatalf("SetReplicaStatePath 1: %v", err)
	}
	if err := replicaSrv1.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("replicaSrv1 Listen: %v", err)
	}
	db1, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/app?tls=false", replicaSrv1.Addr().String()))
	if err != nil {
		t.Fatalf("sql.Open 1: %v", err)
	}
	if _, err := db1.ExecContext(ctx, fmt.Sprintf(
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=%s, SOURCE_USER='root', SOURCE_AUTO_POSITION=1",
		portStr,
	)); err != nil {
		t.Fatalf("CHANGE REPLICATION SOURCE TO: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "START REPLICA"); err != nil {
		t.Fatalf("START REPLICA: %v", err)
	}
	_ = db1.Close()
	_ = replicaSrv1.Close()
	_ = replica1.Close()

	// Write a new row on primary while replica is offline.
	if _, err := primary.Exec(ctx, `INSERT INTO events VALUES (2, 'after-restart')`); err != nil {
		t.Fatalf("primary INSERT 2: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 2: %v", err)
	}

	// Restart replica with the same DB and statePath: it must resume automatically.
	replica2, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica2: %v", err)
	}
	defer func() { _ = replica2.Close() }()
	replicaSrv2 := NewMySQLServer(replica2, "8.4.6-CobaltDB")
	if err := replicaSrv2.SetReplicaStatePath(statePath); err != nil {
		t.Fatalf("SetReplicaStatePath 2: %v", err)
	}
	if err := replicaSrv2.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("replicaSrv2 Listen: %v", err)
	}
	defer func() { _ = replicaSrv2.Close() }()

	db2, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/app?tls=false", replicaSrv2.Addr().String()))
	if err != nil {
		t.Fatalf("sql.Open 2: %v", err)
	}
	defer func() { _ = db2.Close() }()

	deadline := time.Now().Add(3 * time.Second)
	var note string
	for {
		if err := db2.QueryRowContext(ctx, "SELECT note FROM events WHERE id = 2").Scan(&note); err == nil && note == "after-restart" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for auto-resumed replica to replicate row 2")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// The row is applied inside the sync step, before the step marks the
	// IO thread connected, so the status may still read Connecting briefly.
	var srcHost, srcUser, ioRun, sqlRun, execGTID, lastErr string
	var srcPort, autoPos int
	for {
		if err := db2.QueryRowContext(ctx, "SHOW REPLICA STATUS").Scan(
			&srcHost, &srcUser, &srcPort, &ioRun, &sqlRun, &execGTID, &autoPos, &lastErr,
		); err != nil {
			t.Fatalf("SHOW REPLICA STATUS after restart: %v", err)
		}
		if ioRun == "Yes" || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if ioRun != "Yes" || sqlRun != "Yes" || execGTID == "" || lastErr != "" {
		t.Fatalf("unexpected resumed SHOW REPLICA STATUS: io=%q sql=%q gtid=%q err=%q", ioRun, sqlRun, execGTID, lastErr)
	}
}

func TestMySQLReplicaSQLReconnectsAfterPrimaryOutage(t *testing.T) {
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
	ddl := `CREATE TABLE heartbeats (id INT PRIMARY KEY, tag VARCHAR(32))`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}
	if _, err := primary.Exec(ctx, `INSERT INTO heartbeats VALUES (1, 'before-outage')`); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 1: %v", err)
	}

	primarySrv1 := NewMySQLServer(primary, "8.4.6-CobaltDB")
	primarySrv1.SetBinlogDir(binlogDir)
	primarySrv1.SetBinlogWriter(bw)
	if err := primarySrv1.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("primarySrv1 Listen: %v", err)
	}
	primaryAddr := primarySrv1.Addr().String()
	_, portStr, err := net.SplitHostPort(primaryAddr)
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	replica, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()

	replicaSrv := NewMySQLServer(replica, "8.4.6-CobaltDB")
	if err := replicaSrv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("replicaSrv Listen: %v", err)
	}
	defer func() { _ = replicaSrv.Close() }()

	db, err := sql.Open("mysql", fmt.Sprintf("root@tcp(%s)/app?tls=false", replicaSrv.Addr().String()))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, fmt.Sprintf(
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=%s, SOURCE_USER='root', SOURCE_AUTO_POSITION=1, SOURCE_CONNECT_RETRY=1",
		portStr,
	)); err != nil {
		t.Fatalf("CHANGE REPLICATION SOURCE TO: %v", err)
	}
	if _, err := db.ExecContext(ctx, "START REPLICA"); err != nil {
		t.Fatalf("START REPLICA: %v", err)
	}

	// Simulate primary outage by closing primarySrv1.
	_ = primarySrv1.Close()

	// Wait for replica to observe the outage and report Replica_IO_Running = "Connecting".
	// A sync step in flight when the primary closes may take its whole
	// 5 s timeout to fail (a loaded machine, -race): wait past it.
	var srcHost, srcUser, ioRun, sqlRun, execGTID, lastErr string
	var srcPort, autoPos int
	outageDeadline := time.Now().Add(8 * time.Second)
	for {
		if err := db.QueryRowContext(ctx, "SHOW REPLICA STATUS").Scan(
			&srcHost, &srcUser, &srcPort, &ioRun, &sqlRun, &execGTID, &autoPos, &lastErr,
		); err != nil {
			t.Fatalf("SHOW REPLICA STATUS during outage: %v", err)
		}
		if ioRun == "Connecting" && lastErr != "" {
			break
		}
		if time.Now().After(outageDeadline) {
			t.Fatalf("expected Connecting + non-empty Last_Error during outage, got io=%q err=%q", ioRun, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Bring primary back on the same address and write row 2.
	if _, err := primary.Exec(ctx, `INSERT INTO heartbeats VALUES (2, 'after-outage')`); err != nil {
		t.Fatalf("INSERT 2: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 2: %v", err)
	}
	primarySrv2 := NewMySQLServer(primary, "8.4.6-CobaltDB")
	primarySrv2.SetBinlogDir(binlogDir)
	primarySrv2.SetBinlogWriter(bw)
	if err := primarySrv2.Listen(primaryAddr); err != nil {
		t.Fatalf("primarySrv2 Listen(%s): %v", primaryAddr, err)
	}
	defer func() { _ = primarySrv2.Close() }()

	// Replica must automatically reconnect, replicate row 2, and clear Last_Error.
	recoverDeadline := time.Now().Add(5 * time.Second)
	var tag string
	for {
		if err := db.QueryRowContext(ctx, "SELECT tag FROM heartbeats WHERE id = 2").Scan(&tag); err == nil && tag == "after-outage" {
			break
		}
		if time.Now().After(recoverDeadline) {
			t.Fatalf("timed out waiting for replica to reconnect and replicate row 2")
		}
		time.Sleep(50 * time.Millisecond)
	}

	for {
		if err := db.QueryRowContext(ctx, "SHOW REPLICA STATUS").Scan(
			&srcHost, &srcUser, &srcPort, &ioRun, &sqlRun, &execGTID, &autoPos, &lastErr,
		); err != nil {
			t.Fatalf("SHOW REPLICA STATUS after recovery: %v", err)
		}
		if ioRun == "Yes" && sqlRun == "Yes" && lastErr == "" {
			break
		}
		if time.Now().After(recoverDeadline) {
			t.Fatalf("expected recovered replica status Yes/Yes with empty error, got io=%q sql=%q err=%q", ioRun, sqlRun, lastErr)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
