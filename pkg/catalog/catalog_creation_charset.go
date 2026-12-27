package catalog

import "strings"

// Views, triggers and routines keep the character_set_client and
// collation_connection of the session that created them, as MySQL does:
// SHOW CREATE VIEW/TRIGGER/PROCEDURE/FUNCTION and information_schema's
// VIEWS, TRIGGERS and ROUTINES report them (mysqldump restores each
// object under them). The map is keyed like the catalog tree's
// definitions ("view:name", "trg:name", "proc:routine key"); objects
// created without a session report the server's defaults.

// noteCreationCharset records key's creation character sets ("" for
// both forgets them). c.mu must be held.
func (c *Catalog) noteCreationCharset(key, client, connection string) {
	if client == "" && connection == "" {
		delete(c.creationCharsets, key)
		return
	}
	if c.creationCharsets == nil {
		c.creationCharsets = make(map[string][2]string)
	}
	c.creationCharsets[key] = [2]string{client, connection}
}

// SetCreationCharset records the session character sets a view
// ("view:"), trigger ("trg:") or routine ("proc:" + RoutineKey) was just
// created under; "" for both forgets them. The next schema save persists
// them with the definition.
func (c *Catalog) SetCreationCharset(key, client, connection string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if prefix, name, ok := strings.Cut(key, ":"); ok {
		key = prefix + ":" + c.definitionNameLocked(prefix, name)
	}
	c.noteCreationCharset(key, client, connection)
}

// definitionNameLocked is name as the catalog keeps the object of the
// given kind (its stored case), or name itself.
func (c *Catalog) definitionNameLocked(prefix, name string) string {
	switch prefix {
	case "view":
		for n := range c.views {
			if strings.EqualFold(n, name) {
				return n
			}
		}
	case "trg":
		for n := range c.triggers {
			if strings.EqualFold(n, name) {
				return n
			}
		}
	case "proc":
		for n := range c.procedures {
			if strings.EqualFold(n, name) {
				return n
			}
		}
	}
	return name
}

// CreationCharset is the character_set_client and collation_connection
// the object of key (any case) was created under, else the server's
// defaults (utf8mb4 and the database collation).
func (c *Catalog) CreationCharset(key string) (client, connection string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	prefix, name, _ := strings.Cut(key, ":")
	return c.creationCharsetLocked(prefix + ":" + c.definitionNameLocked(prefix, name))
}

// creationCharsetLocked is CreationCharset for a key in the catalog's
// own case (information_schema builds pass stored names).
func (c *Catalog) creationCharsetLocked(key string) (client, connection string) {
	if cs, ok := c.creationCharsets[key]; ok && cs[0] != "" {
		return cs[0], cs[1]
	}
	coll := c.DatabaseCollation()
	return collationCharset(coll), coll
}
