package catalog

import (
	"strings"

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
	if !ok || col.Type != "TEXT" || stmt.OrderBy[0].NullsSpecified || enumValues(col.SQLType) != nil || timeColumn(col) {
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
	from, nullFree := c.orderedWalkStart(c.indexes[idxName], col, stmt.Where, args, desc)
	if nullFree {
		notNull = true // the WHERE compares the column: no NULL row matches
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
	// In row-key order, as the scan expects them (compositeOrderedCandidates):
	// it reverses them for a backward walk (indexBackwardTies) and sorts
	// stably, so tied values come in MySQL's index order. In walk order a
	// DESC walk's ties came out ascending.
	return sortedUniqueKeys(out), true
}

// rangeOnOrderColumn reports whether an ORDER BY <indexed text column>
// LIMIT query bounds that column in the walk's direction in its WHERE
// (orderedWalkStart), so the walk starts at the bound.
func (c *Catalog) rangeOnOrderColumn(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) bool {
	if stmt.Limit == nil || len(stmt.OrderBy) != 1 {
		return false
	}
	col, desc, _, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok || col.Type != "TEXT" {
		return false
	}
	idxName := c.lookupIndexFor(table.Name, col.Name)
	if idxName == "" {
		return false
	}
	from, _ := c.orderedWalkStart(c.indexes[idxName], col, stmt.Where, args, desc)
	return from != ""
}

// orderedWalkStart returns the index key an ordered walk over col starts
// after: the bound a top-level AND conjunct of the WHERE puts on col in
// the walk's direction (col >= v or col > v ascending, col <= v or
// col < v descending), so `WHERE created >= ? ORDER BY created LIMIT 10`
// does not walk past every older entry first (it gave up half way and
// read the whole table). The start may admit a few entries the WHERE
// rejects; the walk evaluates it on every row. nullFree reports a
// conjunct comparing col with a value, which no NULL passes, so an
// ascending walk over a nullable column misses no row.
func (c *Catalog) orderedWalkStart(idx *IndexDef, col *ColumnDef, where query.Expression, args []interface{}, desc bool) (from string, nullFree bool) {
	if where == nil {
		return "", false
	}
	for _, conj := range andConjuncts(where) {
		be, ok := conj.(*query.BinaryExpr)
		if !ok {
			continue
		}
		op := be.Operator
		other := be.Right
		if !isColumnNamed(be.Left, col.Name) {
			if !isColumnNamed(be.Right, col.Name) {
				continue
			}
			other = be.Left
			switch op { // v < col is col > v
			case query.TokenLt:
				op = query.TokenGt
			case query.TokenLte:
				op = query.TokenGte
			case query.TokenGt:
				op = query.TokenLt
			case query.TokenGte:
				op = query.TokenLte
			}
		}
		switch op {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
		default:
			continue
		}
		if len(unqualifiedColumnNames(other)) > 0 || hasSubqueriesInExpr(other) {
			continue // not a constant
		}
		v, err := evaluateExpression(c, nil, nil, other, args)
		if err != nil || v == nil {
			continue
		}
		nullFree = true
		if from != "" || (idx != nil && idx.Folded && columnFolds(col)) {
			continue
		}
		text, isText := datetimeSearchValue(col, v).(string)
		if !isText {
			continue
		}
		key := typeTaggedKey(text)
		switch {
		case !desc && op == query.TokenGte && len(key) > 2:
			from = keyJustBefore(key) // just before every key of v
		case !desc && op == query.TokenGt:
			from = key
		case desc && op == query.TokenLte:
			from = key + "\xff" // just after every key of v
		case desc && op == query.TokenLt:
			from = key
		}
	}
	return from, nullFree
}

// keyJustBefore returns a key that sorts before key and every key it
// prefixes ("S:x27" and "S:x27\x00<row>"), and after nearly every
// smaller one: the last byte decremented followed by 0xff ("S:x26\xff").
func keyJustBefore(key string) string {
	last := key[len(key)-1]
	if last == 0 {
		return key[:len(key)-1]
	}
	return key[:len(key)-1] + string([]byte{last - 1, 0xff})
}

// isColumnNamed reports whether e references the column name (bare or
// qualified).
func isColumnNamed(e query.Expression, name string) bool {
	switch x := e.(type) {
	case *query.Identifier:
		return strings.EqualFold(x.Name, name)
	case *query.QualifiedIdentifier:
		return strings.EqualFold(x.Column, name)
	case *query.ColumnRef:
		return strings.EqualFold(x.Column, name)
	}
	return false
}
