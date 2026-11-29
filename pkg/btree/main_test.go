package btree

import (
	"os"
	"testing"
)

// The package's tests of the in-memory implementation (shards, eviction,
// the legacy serialization) create trees with NewBTree, so they run with
// paged trees off unless COBALTDB_PAGED_TREES=1; the paged tests create
// paged trees explicitly (newPagedBTree, newPagedTree).
func TestMain(m *testing.M) {
	if os.Getenv("COBALTDB_PAGED_TREES") != "1" {
		SetPagedTrees(false)
	}
	os.Exit(m.Run())
}
