package catalog

import "sync/atomic"

// AutoIncrementCounter returns the table's AUTO_INCREMENT counter (the
// last value generated or raised to), or false for an unknown table.
func (c *Catalog) AutoIncrementCounter(tableName string) (int64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, ok := c.tables[tableName]
	if !ok {
		return 0, false
	}
	return atomic.LoadInt64(&table.AutoIncSeq), true
}

// ReleaseAutoIncrementValue gives v back when it is still the last value
// generated: an INSERT ... VALUES ... ON DUPLICATE KEY UPDATE row that
// became an update lets the next row take its value, as MySQL does.
func (c *Catalog) ReleaseAutoIncrementValue(tableName string, v int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if table, ok := c.tables[tableName]; ok {
		c.releaseAutoIncrement(table, v)
	}
}
