package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

// A transaction past 8 MiB of rows reaches a slave as several entries. The
// slave used to apply each as it arrived, so its readers saw part of the
// transaction (and a slave stopped between two chunks kept the first). It
// now holds the chunks and applies the transaction with the last one.
func TestReplicatedChunksApplyWhole(t *testing.T) {
	ctx := context.Background()
	const ddl = "CREATE TABLE big (id INT PRIMARY KEY, c LONGTEXT)"
	master, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer master.Close()
	if _, err := master.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	master.catalog.SetReplicationCapture(true)
	tx, err := master.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO big VALUES (?, REPEAT('x', 3145728))", i); err != nil {
			t.Fatal(err)
		}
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
	payloads, err := replication.EncodeRowsPayloads(ops, commit.AutoInc)
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) < 2 {
		t.Fatalf("%d chunks, want several", len(payloads))
	}

	slave, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer slave.Close()
	if _, err := slave.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	count := func() int64 {
		rows, err := slave.Query(ctx, "SELECT COUNT(*) FROM big")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var n int64
		rows.Next()
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	apply := func(lsn uint64, data []byte) error {
		return slave.applyReplicatedStatement(&replication.WALEntry{LSN: lsn, Data: data})
	}

	// A chunk continuing nothing is refused (the slave reconnects and
	// receives the transaction from its first chunk).
	if err := apply(2, payloads[1]); err == nil || errors.Is(err, replication.ErrApplyDeferred) {
		t.Fatalf("orphan chunk: %v", err)
	}
	// An interrupted delivery: the first chunk again starts over.
	if err := apply(1, payloads[0]); !errors.Is(err, replication.ErrApplyDeferred) {
		t.Fatalf("first chunk: %v", err)
	}
	for i, data := range payloads {
		err := apply(uint64(i+1), data)
		if i < len(payloads)-1 {
			if !errors.Is(err, replication.ErrApplyDeferred) {
				t.Fatalf("chunk %d: %v, want held", i, err)
			}
			if n := count(); n != 0 {
				t.Fatalf("%d rows visible after chunk %d of %d", n, i+1, len(payloads))
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := count(); n != 5 {
		t.Fatalf("%d rows after the last chunk, want 5", n)
	}
}
