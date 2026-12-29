package engine

import (
	"context"
	"testing"
)

func TestExplainEstimateTableRowsUsesAnalyzeStats(t *testing.T) {
	db, err := Open(":memory:", &Options{InMemory: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE metrics_t (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 1; i <= 42; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO metrics_t (id, v) VALUES (?, ?)", i, i*10); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	if _, err := db.Exec(ctx, "ANALYZE TABLE metrics_t"); err != nil {
		t.Fatalf("ANALYZE TABLE: %v", err)
	}

	if got := db.estimateTableRows("metrics_t"); got != 42 {
		t.Fatalf("estimateTableRows(metrics_t) = %d, want 42 after ANALYZE TABLE", got)
	}
	if got := db.estimateTableRows("no_such_table"); got != 1000 {
		t.Fatalf("estimateTableRows(no_such_table) = %d, want 1000 fallback", got)
	}
}
