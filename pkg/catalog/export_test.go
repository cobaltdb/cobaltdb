package catalog

import "fmt"

// Test hooks for the catalog_test package (unique_prefix_legacy_test.go).

// LegacyPrefixKeysForTest makes the unique index named index what a
// database written before key prefixes were enforced holds: no
// PrefixLengths, whole-value keys (rebuilt from the rows), the definition
// stored as such. It changes nothing else.
func LegacyPrefixKeysForTest(c *Catalog, index string) error {
	c.forUpdateMu.Lock()
	defer c.forUpdateMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := c.indexes[index]
	if idx == nil || !idx.prefixKeyed() {
		return fmt.Errorf("%s is not a prefix-keyed index", index)
	}
	table := c.tables[idx.TableName]
	idx.PrefixLengths = nil
	if err := c.storeIndexDef(idx); err != nil {
		return err
	}
	entries, err := expectedIndexEntries(table, idx, c.tableDataTreesLocked(table))
	if err != nil {
		return err
	}
	return c.replaceTreeContentsLocked(c.indexTrees[index], entries)
}

// SetAdoptPrefixKeysHookForTest sets adoptPrefixKeysHook and returns a
// function putting the previous one back.
func SetAdoptPrefixKeysHookForTest(f func(index string) error) func() {
	prev := adoptPrefixKeysHook
	adoptPrefixKeysHook = f
	return func() { adoptPrefixKeysHook = prev }
}

// FailIndexScanForTest makes every scan of the index named index fail with
// err (scanFailTree, catalog_vector_error_test.go), so rebuilding it fails;
// the returned function puts the tree back.
func FailIndexScanForTest(c *Catalog, index string, err error) (restore func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tree := c.indexTrees[index]
	c.indexTrees[index] = &scanFailTree{TreeStore: tree, err: err}
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.indexTrees[index] = tree
	}
}
