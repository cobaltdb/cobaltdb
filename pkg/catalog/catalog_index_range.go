package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Text index ranges. Index keys of strings are "S:" + the value, which sort
// like the values, so `created >= '2024-02-01' AND created < '2024-02-02'`
// on an indexed DATETIME or VARCHAR column reads that slice of the index
// instead of the table (63 ms on 100,000 rows before). Integer keys ("I:5")
// do not sort numerically, so only string bounds on TEXT-class columns are
// served. A TEXT column may still hold numbers (they are stored as given),
// whose keys sort before "S:"; every such key is a candidate too. Callers
// evaluate the WHERE on each row, so the candidates are a superset.

type textRangeBound struct {
	col       string
	val       string
	lower     bool
	inclusive bool
	prefix    bool // upper bound: every value starting with val
}

// textBound recognizes col op 'string' (either way round) on a TEXT-class
// column of tableName.
func (c *Catalog) textBound(tableName string, e query.Expression, args []interface{}) (textRangeBound, bool) {
	b, ok := e.(*query.BinaryExpr)
	if !ok {
		return textRangeBound{}, false
	}
	op := b.Operator
	ident, isIdent := b.Left.(*query.Identifier)
	valExpr := b.Right
	if !isIdent {
		if ident, isIdent = b.Right.(*query.Identifier); !isIdent {
			return textRangeBound{}, false
		}
		valExpr = b.Left
		op = map[query.TokenType]query.TokenType{query.TokenGt: query.TokenLt, query.TokenGte: query.TokenLte,
			query.TokenLt: query.TokenGt, query.TokenLte: query.TokenGte}[op]
	}
	table := c.tables[tableName]
	if table == nil {
		return textRangeBound{}, false
	}
	col := columnByName(table, ident.Name)
	if col == nil || col.Type != "TEXT" {
		return textRangeBound{}, false
	}
	v, ok := c.extractLiteralValue(valExpr, args).(string)
	if !ok {
		return textRangeBound{}, false
	}
	switch op {
	case query.TokenGt, query.TokenGte:
		return textRangeBound{col: col.Name, val: v, lower: true, inclusive: op == query.TokenGte}, true
	case query.TokenLt, query.TokenLte:
		return textRangeBound{col: col.Name, val: v, inclusive: op == query.TokenLte}, true
	}
	return textRangeBound{}, false
}

// textRangePairKeys serves a lower and an upper bound on the same column.
func (c *Catalog) textRangePairKeys(tableName string, l, r query.Expression, args []interface{}) ([]string, bool, error) {
	a, okA := c.textBound(tableName, l, args)
	b, okB := c.textBound(tableName, r, args)
	if !okA || !okB || a.col != b.col || a.lower == b.lower {
		return nil, false, nil
	}
	if !a.lower {
		a, b = b, a
	}
	return c.textRangeKeys(tableName, a.col, &a, &b)
}

// likePrefixKeys serves col LIKE 'prefix%...' (search boxes, autocomplete)
// through col's index: the values starting with the prefix are the range
// [prefix, prefix + "\xff"] (0xff never occurs in UTF-8; it is appended
// after folding). A pattern with
// an ESCAPE clause or starting with a wildcard is not served.
func (c *Catalog) likePrefixKeys(tableName string, e *query.LikeExpr, args []interface{}) ([]string, bool, error) {
	ident, ok := e.Expr.(*query.Identifier)
	if !ok || e.Not || e.Escape != nil {
		return nil, false, nil
	}
	pattern, ok := c.extractLiteralValue(e.Pattern, args).(string)
	if !ok {
		return nil, false, nil
	}
	end := strings.IndexAny(pattern, "%_\\")
	if end <= 0 {
		return nil, false, nil
	}
	table := c.tables[tableName]
	if table == nil {
		return nil, false, nil
	}
	col := columnByName(table, ident.Name)
	if col == nil || col.Type != "TEXT" {
		return nil, false, nil
	}
	prefix := pattern[:end]
	return c.textRangeKeys(tableName, col.Name,
		&textRangeBound{col: col.Name, val: prefix, lower: true, inclusive: true},
		&textRangeBound{col: col.Name, val: prefix, inclusive: true, prefix: true})
}

// textRangeKeys returns the row keys an index on col lists for values
// within [lo, hi] (nil: unbounded), the transaction's own rows in the
// range included (they may repeat), or ok false when there is no usable
// index or the range holds over a quarter of it.
func (c *Catalog) textRangeKeys(tableName, colName string, lo, hi *textRangeBound) ([]string, bool, error) {
	idxName := c.lookupIndexFor(tableName, colName)
	if idxName == "" {
		return nil, false, nil
	}
	idx := c.indexes[idxName]
	tree, ok := c.indexTrees[idxName].(interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false, nil
	}
	col := columnByName(c.tables[tableName], colName)
	if timeColumn(col) {
		return nil, false, nil // TIME keys do not sort in time order
	}
	bound := func(v string) string {
		if col != nil {
			if n, ok := datetimeSearchValue(col, v).(string); ok {
				v = n // a date bound on a DATETIME column is midnight
			}
		}
		return indexColumnKey(idx, col, v)
	}
	start, end := "S:", "S;" // every string key
	if lo != nil {
		start = bound(lo.val)
	}
	if hi != nil {
		end = bound(hi.val) + "\x00\xff"
		if hi.prefix {
			end = bound(hi.val) + "\xff"
		}
	}
	if start > end {
		return []string{}, true, nil
	}
	limit := tree.Size() / 4
	other, ok, err := tree.KeysInRange(nil, []byte("S:"), limit) // numbers and booleans
	if err != nil || !ok {
		return nil, false, err
	}
	inRange, ok, err := tree.KeysInRange([]byte(start), []byte(end), limit-len(other))
	if err != nil || !ok {
		return nil, false, err
	}
	keys := make([]string, 0, len(other)+len(inRange))
	for _, list := range [][]string{other, inRange} {
		for _, k := range list {
			rowKey, err := tree.Get([]byte(k))
			if err != nil {
				continue // removed since the key list was taken
			}
			keys = append(keys, string(rowKey))
		}
	}
	// The index tree learns the transaction's own rows at COMMIT; the
	// pending index overlay names those in the range, so the keys are
	// complete (indexCandidateKeys reports them so).
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		keys = append(keys, ts.pendingIndexRangeRows(idxName, nil, []byte("S:"))...)
		keys = append(keys, ts.pendingIndexRangeRows(idxName, []byte(start), []byte(end))...)
	}
	return keys, true, nil
}
