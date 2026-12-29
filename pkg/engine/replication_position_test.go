package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

// A slave persists a replicated DDL (catalog and trees flushed) before its
// state file records the entry, so a slave stopped between the two received
// the DDL again after a restart: CREATE INDEX failed with 1061 on every
// reconnect (a replication soak's slave never caught up again), and the
// row entries before an ALTER would have been written again over the new
// column layout. The DDL now saves its position with the schema, and
// entries up to it are skipped.
func TestReplicatedDDLPositionSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	// The master's row entry: an INSERT into the table before the ALTER.
	master, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer master.Close()
	if _, err := master.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	master.catalog.SetReplicationCapture(true)
	tx, err := master.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (1, 10)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	commit := master.catalog.TakeCommittedReplication()
	master.catalog.SetReplicationCapture(false)
	if commit == nil {
		t.Fatal("no committed writes captured")
	}
	ops := make([]replication.RowOp, len(commit.Ops))
	for i, op := range commit.Ops {
		ops[i] = replication.RowOp{Tree: op.Tree, Index: op.Index, Key: op.Key, Value: op.Value, Deleted: op.Deleted}
	}
	rows, err := replication.EncodeRowsPayloads(ops, commit.AutoInc)
	if err != nil || len(rows) != 1 {
		t.Fatalf("row payloads: %d, %v", len(rows), err)
	}
	stmt := func(sql string) []byte {
		data, err := replication.EncodeStatementPayload(sql, nil, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	entries := []*replication.WALEntry{
		{LSN: 1, Data: stmt("CREATE TABLE t (id INT PRIMARY KEY, v INT)")},
		{LSN: 2, Data: rows[0]},
		{LSN: 3, Data: stmt("ALTER TABLE t ADD COLUMN w INT DEFAULT 7")},
		{LSN: 4, Data: stmt("CREATE INDEX ix_v ON t (v)")},
	}

	path := filepath.Join(t.TempDir(), "slave.cb")
	slave, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := slave.applyReplicatedStatement(e); err != nil {
			t.Fatalf("LSN %d: %v", e.LSN, err)
		}
	}
	if pos := slave.catalog.ReplicationPosition(); pos != 4 {
		t.Fatalf("position %d after the DDL, want 4", pos)
	}
	// Stopped before the state file recorded anything: the master resends
	// every entry.
	if err := slave.Close(); err != nil {
		t.Fatal(err)
	}
	slave, err = Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer slave.Close()
	for _, e := range entries {
		if err := slave.applyReplicatedStatement(e); err != nil {
			t.Fatalf("LSN %d again: %v", e.LSN, err)
		}
	}
	// A later entry applies, and a statement that changes no schema leaves
	// the position alone.
	if err := slave.applyReplicatedStatement(&replication.WALEntry{LSN: 5, Data: stmt("INSERT INTO t (id, v) VALUES (2, 20)")}); err != nil {
		t.Fatal(err)
	}
	if pos := slave.catalog.ReplicationPosition(); pos != 4 {
		t.Fatalf("position %d after a DML statement, want 4", pos)
	}
	r, err := slave.Query(ctx, "SELECT id, v, w FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var got [][3]int64
	for r.Next() {
		var row [3]int64
		if err := r.Scan(&row[0], &row[1], &row[2]); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	want := [][3]int64{{1, 10, 7}, {2, 20, 7}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("rows %v, want %v", got, want)
	}
}

// A master clears a position kept from when it was a slave: its snapshots
// would otherwise make its own slaves skip its entries.
func TestReplicationPositionClearedAndSetBySnapshot(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.catalog.SetReplicationPosition(42); err != nil {
		t.Fatal(err)
	}
	if got := db.catalog.ReplicationPosition(); got != 42 {
		t.Fatalf("position %d, want 42", got)
	}
	if err := db.catalog.ClearReplicationPosition(); err != nil {
		t.Fatal(err)
	}
	if got := db.catalog.ReplicationPosition(); got != 0 {
		t.Fatalf("position %d after clearing, want 0", got)
	}
	if err := db.catalog.ClearReplicationPosition(); err != nil {
		t.Fatal(err)
	}
}
