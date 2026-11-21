package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestFullTextOnPartitionedTable pins MySQL 8.4's 1214: InnoDB has no
// FULLTEXT index on a partitioned table, so CREATE TABLE with both, ADD
// FULLTEXT to a partitioned table and partitioning a table with one are
// refused (they were accepted, and a dump of the schema failed to load
// into MySQL). The failed CREATE TABLE leaves no table.
func TestFullTextOnPartitionedTable(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	const want = "The used table type doesn't support FULLTEXT indexes"
	refused := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	refused("CREATE TABLE pf (id INT, note TEXT, FULLTEXT KEY ft (note)) PARTITION BY HASH (id) PARTITIONS 2")
	if _, err := db.Exec(ctx, "SELECT * FROM pf"); err == nil {
		t.Error("the refused CREATE TABLE left a table")
	}
	mustExec(t, db, ctx, "CREATE TABLE pp (id INT, note TEXT) PARTITION BY HASH (id) PARTITIONS 2")
	refused("ALTER TABLE pp ADD FULLTEXT KEY ft (note)")
	refused("CREATE FULLTEXT INDEX ft ON pp (note)")
	mustExec(t, db, ctx, "CREATE TABLE pt (id INT, note TEXT, FULLTEXT KEY ft (note))")
	refused("ALTER TABLE pt PARTITION BY HASH (id) PARTITIONS 2")
}
