package catalog

import "strings"

// ColumnKeyInfo describes a table column for result-set metadata: its
// name and the flags MySQL sends with a column read from it.
type ColumnKeyInfo struct {
	Name                                                       string
	NotNull, PrimaryKey, UniqueKey, MultipleKey, AutoIncrement bool
	PartKey                                                    bool // part of any key
	NoDefault                                                  bool // NOT NULL without a DEFAULT (and not AUTO_INCREMENT)
	Zerofill                                                   int  // ZEROFILL: the width values are padded to (ZerofillWidth)
}

// ColumnKeyInfos returns the visible columns of a base table in
// definition order with their key flags, as MySQL derives them: PRI_KEY
// for every primary key column, UNIQUE_KEY for the column of a
// one-column unique index, MULTIPLE_KEY for the first column of any other
// index. ok is false for anything but a base table.
func (c *Catalog) ColumnKeyInfos(table string) ([]ColumnKeyInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, exists := c.tables[table]
	if !exists {
		return nil, false
	}
	pk := make(map[string]bool, len(t.PrimaryKey))
	for _, name := range t.PrimaryKey {
		pk[strings.ToLower(name)] = true
	}
	unique := map[string]bool{}
	multiple := map[string]bool{}
	part := make(map[string]bool, len(pk))
	for name := range pk {
		part[name] = true
	}
	for _, idx := range c.indexes {
		if idx == nil || idx.Hidden || !strings.EqualFold(idx.TableName, table) || len(idx.Columns) == 0 {
			continue
		}
		for _, col := range idx.Columns {
			part[strings.ToLower(col)] = true
		}
		first := strings.ToLower(idx.Columns[0])
		if idx.Unique && len(idx.Columns) == 1 {
			unique[first] = true
		} else {
			multiple[first] = true
		}
	}
	out := make([]ColumnKeyInfo, 0, len(t.Columns))
	for _, col := range t.Columns {
		if col.Hidden || col.Invisible {
			continue
		}
		lower := strings.ToLower(col.Name)
		out = append(out, ColumnKeyInfo{
			Name:          col.Name,
			NotNull:       col.NotNull || pk[lower],
			PrimaryKey:    pk[lower],
			UniqueKey:     unique[lower] && !pk[lower],
			MultipleKey:   multiple[lower] && !pk[lower] && !unique[lower],
			AutoIncrement: col.AutoIncrement,
			PartKey:       part[lower],
			NoDefault:     (col.NotNull || pk[lower]) && col.Default == "" && col.defaultExpr == nil && !col.AutoIncrement,
		})
		if w, ok := ZerofillWidth(col.SQLType); ok {
			out[len(out)-1].Zerofill = w
		}
	}
	return out, true
}
