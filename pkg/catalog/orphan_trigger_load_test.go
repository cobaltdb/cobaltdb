package catalog

import "testing"

// A database whose catalog holds a trigger on a missing table (DROP TABLE
// used to leave the table's triggers behind) failed to open with "trigger
// ... references missing table or view". Load skips such a trigger.
func TestLoadSkipsTriggerOfMissingTable(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	if err := c.storeTriggerDef("orphan", "CREATE TRIGGER orphan AFTER INSERT ON nothere FOR EACH ROW BEGIN INSERT INTO x VALUES (1); END"); err != nil {
		t.Fatal(err)
	}
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	reloaded := New(c.tree, pool, nil)
	if err := reloaded.Load(); err != nil {
		t.Fatalf("Load with an orphaned trigger: %v", err)
	}
	if _, ok := reloaded.triggers["orphan"]; ok {
		t.Error("the orphaned trigger was loaded")
	}
}
