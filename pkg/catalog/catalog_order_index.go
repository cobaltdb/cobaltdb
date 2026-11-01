package catalog

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ORDER BY <indexed text column> [DESC] LIMIT n: "the latest N posts" by
// a DATETIME or VARCHAR column. It read and sorted the whole table (100 ms
// on 100,000 rows). String index keys ("S:" + value) sort like the values,
// so orderedIndexCandidates walks the index from the matching end, reads
// each row and applies the WHERE until it has n+offset rows; the normal
// path then sorts and limits just those. Rows with a NULL in the column
// have no index entry: ASC (NULLs first, as in MySQL) needs a NOT NULL
// column, and a DESC walk that runs out of entries falls back to the full
// read when the column allows NULL. Columns holding non-string values (their keys sort
// apart) are not served.

func (c *Catalog) orderedIndexCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) ([]string, bool) {
	col, desc, want, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok || col.Type != "TEXT" || stmt.OrderBy[0].NullsSpecified || enumValues(col.SQLType) != nil {
		return nil, false // (an ENUM sorts by position, not by its index keys)
	}
	notNull := col.NotNull || col.PrimaryKey || containsFold(table.PrimaryKey, col.Name)
	idxName := c.lookupIndexFor(table.Name, col.Name)
	if idxName == "" {
		return nil, false
	}
	idxTree, ok := c.indexTrees[idxName].(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false
	}
	tableTree, ok := c.tableTrees[table.Name]
	if !ok {
		return nil, false
	}
	tableTree = c.tableTreeForRead(table.Name, tableTree)
	// An index with an entry per table row (no NULLs, no tombstones)
	// misses no row either.
	if !notNull && idxTree.Size() >= int(tableTree.Size()) {
		notNull = true
	}
	if !desc && !notNull {
		return nil, false
	}
	if other, ok, err := idxTree.KeysInRange(nil, []byte("S:"), 1); err != nil || !ok || len(other) > 0 {
		return nil, false // non-string values
	}
	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	limit := idxTree.Size() / 2 // past this, the full read is as cheap
	var out []string
	scanned := 0
	from := ""
	for len(out) < want {
		keys, err := idxTree.KeysPage(from, batch, desc)
		if err != nil {
			return nil, false
		}
		if len(keys) == 0 {
			break
		}
		for _, k := range keys {
			scanned++
			rowKey, err := idxTree.Get([]byte(k))
			if err != nil {
				continue // removed since it was listed
			}
			value, err := tableTree.Get(rowKey)
			if err != nil {
				continue
			}
			row, live, err := decodeLiveRow(value, len(table.Columns))
			if err != nil {
				return nil, false
			}
			matched := live
			if live && stmt.Where != nil {
				if matched, err = evaluateWhere(c, row, table.Columns, stmt.Where, args); err != nil {
					return nil, false
				}
			}
			if matched {
				out = append(out, string(rowKey))
				if len(out) >= want {
					break
				}
			}
		}
		if scanned > limit && len(out) < want {
			return nil, false
		}
		from = keys[len(keys)-1]
		if batch < 4096 {
			batch *= 2
		}
	}
	if len(out) < want && !notNull {
		return nil, false // the rest may be NULLs, which come last in DESC
	}
	return out, true
}
