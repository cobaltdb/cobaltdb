package catalog

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Access paths for EXPLAIN. EXPLAIN asked the cost-based optimizer package,
// which the read paths do not consult, so it printed "Seq Scan" with a
// guessed 1,000 rows for lookups served by an index. These report what the
// read paths do with the same selection functions.

// PrimaryKeyAccess is the index name TableAccess and JoinAccess report for
// primary-key lookups.
const PrimaryKeyAccess = "PRIMARY"

// TableAccess reports how a read of tableName (alias: how the statement
// names it) filtered by where finds its rows: through an index or the
// primary key (indexed; index is the index name, PrimaryKeyAccess, or ""
// when several lookups combine) or by scanning the table. rows is the
// number of candidate keys of a lookup, else the table's row count.
// Placeholders count as unknown values, so a lookup on one reads as a scan.
func (c *Catalog) TableAccess(tableName, alias string, where query.Expression) (index string, indexed bool, rows int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, ok := c.tables[tableName]
	if !ok {
		return "", false, 0
	}
	if tree, ok := c.tableTrees[table.Name]; ok {
		rows = int64(tree.Size())
	}
	if where == nil || table.Partition != nil {
		return "", false, rows
	}
	unqualified := unqualifyIndexExpr(where, table.Name, []string{alias})
	if c.invisibleColumns.Load() {
		unqualified = functionalIndexWhere(table, unqualified, []string{table.Name, alias})
	}
	keys, ok, err := c.indexKeysForWhere(table.Name, unqualified, nil)
	if err != nil || !ok {
		return "", false, rows
	}
	if idxName, _, _ := c.compositePrefixIndex(table.Name, unqualified, nil); idxName != "" {
		index = idxName
	} else if idxName, _, _ := c.findUsableIndexWithArgs(table.Name, unqualified, nil); idxName != "" {
		index = idxName
	}
	if index == "__PK__" {
		index = PrimaryKeyAccess
	}
	return index, true, int64(len(keys))
}

// JoinAccess reports the index (or PrimaryKeyAccess) a JOIN reads its
// table's matching rows through, for an ON equality with the left tables;
// "" when the join reads the whole table.
func (c *Catalog) JoinAccess(join *query.JoinClause) string {
	if join.Condition == nil || join.Natural || len(join.Using) > 0 ||
		join.Type == query.TokenRight || join.Type == query.TokenFull || join.Type == query.TokenCross {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	table := c.joinBaseTable(join.Table)
	if table == nil {
		return ""
	}
	alias := join.Table.Name
	if join.Table.Alias != "" {
		alias = join.Table.Alias
	}
	for _, conj := range andConjuncts(join.Condition) {
		col, _, found := joinEquality(conj, alias, table)
		if !found {
			continue
		}
		switch idx := c.indexForColumn(table.Name, col); idx {
		case "":
		case "__PK__":
			return PrimaryKeyAccess
		default:
			return idx
		}
	}
	return ""
}
