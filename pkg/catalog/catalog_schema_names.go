package catalog

import (
	"sort"
	"strings"
)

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

// ForgetSchemaName removes a recorded name (DROP DATABASE of a name other
// than the session's).
func (c *Catalog) ForgetSchemaName(name string) error {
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
	if _, err := c.tree.Get(key); err != nil {
		return nil
	}
	return c.tree.Delete(key)
}

// SchemaNames returns the recorded names of the database.
func (c *Catalog) SchemaNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.schemaNamesLocked()
}

// DatabaseNames lists the database's names as SHOW DATABASES and
// information_schema.SCHEMATA report them: current (the session's) and the
// recorded ones, with information_schema, sorted. MySQL lists every
// database created; listing only the session's made installers that check
// SCHEMATA before CREATE DATABASE (Zabbix) create their schema again on
// every start ("table already exists").
func (c *Catalog) DatabaseNames(current string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.databaseNamesLocked(current)
}

// SetExtraDatabaseNames gives SHOW DATABASES and SCHEMATA more names: the
// other databases of a server in multi-database mode, each its own
// engine instance (pkg/protocol Databases).
func (c *Catalog) SetExtraDatabaseNames(names func() []string) {
	c.extraDatabaseNames.Store(names)
}

func (c *Catalog) databaseNamesLocked(current string) []string {
	names := []string{"information_schema"}
	seen := map[string]bool{"information_schema": true}
	all := append([]string{current}, c.schemaNamesLocked()...)
	if extra, ok := c.extraDatabaseNames.Load().(func() []string); ok && extra != nil {
		all = append(all, extra()...)
	}
	for _, name := range all {
		if lower := strings.ToLower(name); name != "" && !seen[lower] {
			seen[lower] = true
			names = append(names, name)
		}
	}
	sort.Slice(names, func(i, j int) bool { return strings.ToLower(names[i]) < strings.ToLower(names[j]) })
	return names
}

func (c *Catalog) schemaNamesLocked() []string {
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
