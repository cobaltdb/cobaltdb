package engine

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
)

func TestFlushCommittedBinlogRows(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rowlog.db")
	binlogDir := filepath.Join(dir, "binlog")

	db, err := Open(dbPath, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:        binlogDir,
		ServerID:   1,
		ServerUUID: db.ServerUUID(),
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	defer func() { _ = bw.Close() }()
	db.SetBinlogWriter(bw)
	defer db.SetBinlogWriter(nil)

	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(64), price DOUBLE)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	// Discard DDL catalog writes before testing DML row emission.
	db.catalog.DiscardCommittedReplication()

	if _, err := db.Exec(ctx, `INSERT INTO items VALUES (1, 'widget', 9.5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	n, err := db.FlushCommittedBinlogRows("app")
	if err != nil {
		t.Fatalf("FlushCommittedBinlogRows(INSERT): %v", err)
	}
	if n != 1 {
		t.Fatalf("INSERT emitted %d txns, want 1", n)
	}

	if _, err := db.Exec(ctx, `UPDATE items SET name = 'gadget' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	n, err = db.FlushCommittedBinlogRows("app")
	if err != nil {
		t.Fatalf("FlushCommittedBinlogRows(UPDATE): %v", err)
	}
	if n != 1 {
		t.Fatalf("UPDATE emitted %d txns, want 1", n)
	}

	if _, err := db.Exec(ctx, `DELETE FROM items WHERE id = 1`); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	n, err = db.FlushCommittedBinlogRows("app")
	if err != nil {
		t.Fatalf("FlushCommittedBinlogRows(DELETE): %v", err)
	}
	if n != 1 {
		t.Fatalf("DELETE emitted %d txns, want 1", n)
	}

	segPath := filepath.Join(binlogDir, bw.CurrentFile())
	types, err := binlog.VerifySegment(segPath)
	if err != nil {
		t.Fatalf("VerifySegment: %v", err)
	}
	var sawTableMap, sawWriteRows, sawUpdateRows, sawDeleteRows bool
	for _, tp := range types {
		switch tp {
		case binlog.EventTableMap:
			sawTableMap = true
		case binlog.EventWriteRowsV2:
			sawWriteRows = true
		case binlog.EventUpdateRowsV2:
			sawUpdateRows = true
		case binlog.EventDeleteRowsV2:
			sawDeleteRows = true
		}
	}
	if !sawTableMap || !sawWriteRows || !sawDeleteRows {
		t.Fatalf("unexpected event types %v (tableMap=%v writeRows=%v updateRows=%v deleteRows=%v)", types, sawTableMap, sawWriteRows, sawUpdateRows, sawDeleteRows)
	}
	t.Logf("captured event types: %v (updateRows=%v)", types, sawUpdateRows)
	res, err := binlog.RepairSegmentTail(segPath)
	if err != nil {
		t.Fatalf("RepairSegmentTail: %v", err)
	}
	if res.TruncatedBytes != 0 || res.LastGNO != 3 {
		t.Fatalf("unexpected recovery result: %+v", res)
	}
}
