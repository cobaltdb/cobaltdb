package catalog

import "strings"

// Schema names. The engine holds one database, which clients know by the
// names they connect with, USE or CREATE DATABASE; DROP DATABASE acts
// only on such a name. The names lived in memory only, so after a restart
// `DROP DATABASE IF EXISTS app; CREATE DATABASE app` (test and install
// scripts) dropped nothing and the old tables stayed. They are kept in the
// catalog tree under "schema:<name>".

const schemaNamePrefix = "schema:"

// NoteSchemaName records name (lower-cased) as a name of the database.
func (c *Catalog) NoteSchemaName(name string) error {
	name = strings.ToLower(name)
	if c == nil || name == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tree == nil {
		return nil
	}
	key := []byte(schemaNamePrefix + name)
	if _, err := c.tree.Get(key); err == nil {
		return nil
	}
	return c.tree.Put(key, []byte("{}"))
}

// SchemaNames returns the recorded names of the database.
func (c *Catalog) SchemaNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.tree == nil {
		return nil
	}
	iter, err := c.tree.Scan([]byte(schemaNamePrefix), []byte(schemaNamePrefix+"\xff"))
	if err != nil {
		return nil
	}
	defer iter.Close()
	var names []string
	for iter.HasNext() {
		key, _, err := iter.Next()
		if err != nil {
			break
		}
		if k := string(key); strings.HasPrefix(k, schemaNamePrefix) {
			names = append(names, k[len(schemaNamePrefix):])
		}
	}
	return names
}
