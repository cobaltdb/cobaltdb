package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestPartitionReorganizeBounds pins MySQL 8.4: REORGANIZE PARTITION
// into RANGE bounds that do not increase strictly is 1493 (it was
// accepted, and the table had two partitions ending at 2025), and a value
// no RANGE/LIST COLUMNS partition takes is "Table has no partition for
// value from column_list".
func TestPartitionReorganizeBounds(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE pt (id INT NOT NULL, d DATE NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (YEAR(d)) (PARTITION p2024 VALUES LESS THAN (2025), PARTITION p2025 VALUES LESS THAN (2026))")
	mustExec(t, db, ctx, "INSERT INTO pt VALUES (1, '2024-06-01'), (2, '2025-06-01')")
	_, err = db.Exec(ctx, "ALTER TABLE pt REORGANIZE PARTITION p2025 INTO (PARTITION p2025a VALUES LESS THAN (2025), PARTITION p2025b VALUES LESS THAN (2026))")
	if err == nil || !strings.Contains(err.Error(), "strictly increasing") {
		t.Errorf("REORGANIZE into a non-increasing bound: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT PARTITION_NAME FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'pt' ORDER BY PARTITION_ORDINAL_POSITION"); got != "p2024;p2025" {
		t.Errorf("partitions after the refused REORGANIZE: %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE pl (id INT, c CHAR(2)) PARTITION BY LIST COLUMNS (c) (PARTITION pe VALUES IN ('TR', 'DE'), PARTITION pa VALUES IN ('US'))")
	if _, err := db.Exec(ctx, "INSERT INTO pl VALUES (3, 'FR')"); err == nil || err.Error() != "Table has no partition for value from column_list" {
		t.Errorf("LIST COLUMNS miss: %v", err)
	}
}
