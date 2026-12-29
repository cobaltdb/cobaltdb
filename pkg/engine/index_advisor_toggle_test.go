package engine

import (
	"context"
	"testing"
)

func TestSetIndexAdvisorEnabledToggle(t *testing.T) {
	db, err := Open(":memory:", &Options{InMemory: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE items (id INT PRIMARY KEY, sku VARCHAR(32))"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	if !db.IndexAdvisorEnabled() {
		t.Fatal("expected IndexAdvisorEnabled() == true by default")
	}

	db.SetIndexAdvisorEnabled(false)
	if db.IndexAdvisorEnabled() {
		t.Fatal("expected IndexAdvisorEnabled() == false after disable")
	}
	db.ResetIndexAdvisor()

	for i := 0; i < 5; i++ {
		rows, err := db.Query(ctx, "SELECT id FROM items WHERE sku = 'abc'")
		if err != nil {
			t.Fatalf("Query %d: %v", i, err)
		}
		_ = rows.Close()
	}
	if recs := db.GetIndexRecommendations(); len(recs) != 0 {
		t.Fatalf("expected 0 recommendations while disabled, got %d", len(recs))
	}

	db.SetIndexAdvisorEnabled(true)
	if !db.IndexAdvisorEnabled() {
		t.Fatal("expected IndexAdvisorEnabled() == true after re-enable")
	}
}
