package catalog

import "strings"

// MySQL sorts a table's keys when it prepares them (sort_keys): UNIQUE
// keys without a nullable part first. A key's nullable part is decided
// when the key is prepared, in definition order, so a UNIQUE key defined
// before the PRIMARY KEY that makes its column NOT NULL counts as having
// one: CREATE TABLE t (a INT, b INT, UNIQUE KEY ub (b), UNIQUE KEY ua (a),
// PRIMARY KEY (a)) lists ub before ua. The next ALTER TABLE prepares the
// keys again from their stored order, PRIMARY first, and ua moves ahead.

// MarkNullPartKeys marks table's indexes named (display names) as having
// had a nullable part when they were prepared.
func (c *Catalog) MarkNullPartKeys(table string, names []string) {
	if len(names) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, table) || !idx.Unique {
			continue
		}
		for _, name := range names {
			if strings.EqualFold(idx.DisplayName(), name) {
				idx.NullPart = true
			}
		}
	}
}

// NullableUniqueKeyColumns lists, per display name, the columns of
// table's UNIQUE indexes that are nullable now (lower-cased).
func (c *Catalog) NullableUniqueKeyColumns(table string) map[string][]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[strings.ToLower(table)]
	if !ok {
		return nil
	}
	out := map[string][]string{}
	for _, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, table) || !idx.Unique || idx.Hidden {
			continue
		}
		for _, name := range idx.Columns {
			col := columnByName(t, name)
			if col != nil && !col.NotNull && !col.PrimaryKey && !containsFold(t.PrimaryKey, name) {
				out[strings.ToLower(idx.DisplayName())] = append(out[strings.ToLower(idx.DisplayName())], strings.ToLower(name))
			}
		}
	}
	return out
}

// ResetNullPartKeys is the key preparation of an ALTER TABLE of table:
// every key is prepared again with its columns' nullability, except that
// the keys in nullable (NullableUniqueKeyColumns before the ALTER) are
// prepared before a PRIMARY KEY the ALTER added, so one with a column
// the new key made NOT NULL keeps a nullable part. notNull names columns
// the ALTER itself declared NOT NULL (lower-cased).
func (c *Catalog) ResetNullPartKeys(table string, nullable map[string][]string, primaryAdded bool, notNull map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.tables[strings.ToLower(table)]
	for _, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, table) {
			continue
		}
		idx.NullPart = false
		if !primaryAdded || t == nil || !idx.Unique {
			continue
		}
		for _, name := range nullable[strings.ToLower(idx.DisplayName())] {
			if !notNull[name] && containsFold(t.PrimaryKey, name) {
				idx.NullPart = true
				break
			}
		}
	}
}
