package catalog

import (
	"encoding/binary"
	"fmt"
)

// The replication position a slave applied, kept in the catalog tree, so
// it is saved with the schema. A replicated DDL is persisted (catalog and
// every tree flushed) before the slave's state file records its position;
// a slave stopped between the two received the DDL again on restart, and
// CREATE INDEX failed with 1061 on every reconnect, or rows of an earlier
// entry would have been applied again over a table the DDL had changed.
// The engine sets the position with the DDL (DB.persistSchemaAt) and skips
// entries at or before it.
const replicationPositionKey = "repl:applied_lsn"

// ReplicationPosition returns the replication position stored in the
// catalog, 0 when none is.
func (c *Catalog) ReplicationPosition() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.tree == nil {
		return 0
	}
	v, err := c.tree.Get([]byte(replicationPositionKey))
	if err != nil || len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

// SetReplicationPosition stores lsn as the catalog's replication position;
// it becomes durable with the next catalog save and tree flush.
func (c *Catalog) SetReplicationPosition(lsn uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tree == nil {
		return nil
	}
	var v [8]byte
	binary.BigEndian.PutUint64(v[:], lsn)
	if err := c.tree.Put([]byte(replicationPositionKey), v[:]); err != nil {
		return fmt.Errorf("store replication position: %w", err)
	}
	return nil
}

// ClearReplicationPosition removes the stored position: a master numbers
// its own entries, so a position kept from when it was a slave would make
// its slaves skip them after a snapshot.
func (c *Catalog) ClearReplicationPosition() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tree == nil {
		return nil
	}
	key := []byte(replicationPositionKey)
	if _, err := c.tree.Get(key); err != nil {
		return nil
	}
	return c.tree.Delete(key)
}
