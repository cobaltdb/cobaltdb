package catalog

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Composite index lookups. findUsableIndexWithArgs serves one equality, so
// `company_id = ? AND number = ?` looked up the rows of the company through
// any index starting with company_id and filtered them: with UNIQUE
// (company_id, number) and 50,000 invoices of one company, each lookup
// (Invoice Ninja checks every new number this way) read the 50,000 rows,
// slower than a full scan. A WHERE whose top-level equalities cover two or
// more leading columns of a composite index is served by that index with
// the whole prefix: a point read when it is unique and fully covered, a
// prefix range otherwise.

// compositeEquality is one `column = value` (or `column IS NULL`)
// conjunct of a WHERE.
type compositeEquality struct {
	value  interface{}
	isNull bool // col IS NULL: usable only by an index that holds NULLs
}

// compositePrefixKeys lists the row keys a composite index prefix lookup
// finds for where; ok is false when no index has two or more leading
// columns fixed by equalities.
func (c *Catalog) compositePrefixKeys(tableName string, where query.Expression, args []interface{}) ([]string, bool, error) {
	bestName, bestK, eqs := c.compositePrefixIndex(tableName, where, args)
	if bestName == "" {
		return nil, false, nil
	}
	return c.compositePrefixLookup(tableName, bestName, bestK, eqs)
}

// compositePrefixIndex picks the composite index whose leading columns the
// WHERE's equalities fix the most of (two at least; a unique index fully
// covered wins a tie), with the count and the equalities; "" when none.
func (c *Catalog) compositePrefixIndex(tableName string, where query.Expression, args []interface{}) (string, int, map[string]compositeEquality) {
	table := c.tables[tableName]
	if table == nil || where == nil {
		return "", 0, nil
	}
	eqs := map[string]compositeEquality{}
	for _, cj := range andConjuncts(where) {
		if isn, ok := cj.(*query.IsNullExpr); ok && !isn.Not {
			if id, ok := isn.Expr.(*query.Identifier); ok {
				eqs[strings.ToLower(id.Name)] = compositeEquality{isNull: true}
			}
			continue
		}
		be, isBin := cj.(*query.BinaryExpr)
		if !isBin || be.Operator != query.TokenEq {
			continue
		}
		col, valExpr := "", query.Expression(nil)
		if id, ok := be.Left.(*query.Identifier); ok {
			col, valExpr = id.Name, be.Right
		} else if id, ok := be.Right.(*query.Identifier); ok {
			col, valExpr = id.Name, be.Left
		}
		if col == "" {
			continue
		}
		if _, isCol := valExpr.(*query.Identifier); isCol {
			continue
		}
		v := c.extractLiteralValue(valExpr, args)
		if v == nil {
			continue
		}
		coerced, ok := c.coerceIndexSearchValue(tableName, col, v)
		if !ok {
			continue
		}
		eqs[strings.ToLower(col)] = compositeEquality{value: coerced}
	}
	if len(eqs) < 2 {
		return "", 0, nil
	}
	bestName, bestK := "", 0
	names := make([]string, 0, 4)
	for name, idx := range c.indexes {
		if idx.TableName == tableName {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		idx := c.indexes[name]
		if idx.Status != IndexActive || len(idx.Columns) < 2 {
			continue
		}
		k := 0
		for _, col := range idx.Columns {
			eq, fixed := eqs[strings.ToLower(col)]
			if !fixed || !indexServesColumn(table, idx, col) || query.IsFunctionalKeyPart(col) || (eq.isNull && !indexHoldsNulls(idx)) {
				break
			}
			k++
		}
		if k < 2 {
			continue
		}
		// Rows with a NULL in a column after the prefix have no entry in
		// an index built without them.
		if k < len(idx.Columns) && !indexHoldsNulls(idx) && !columnsNotNull(table, idx.Columns[k:]) {
			continue
		}
		better := k > bestK
		if k == bestK && bestName != "" {
			b := c.indexes[bestName]
			full := idx.Unique && k == len(idx.Columns)
			bestFull := b.Unique && bestK == len(b.Columns)
			better = full && !bestFull
		}
		if better {
			bestName, bestK = name, k
		}
	}
	return bestName, bestK, eqs
}

// compositePrefixLookup reads the row keys under the first bestK columns'
// values in index bestName, the transaction's pending rows included.
func (c *Catalog) compositePrefixLookup(tableName, bestName string, bestK int, eqs map[string]compositeEquality) ([]string, bool, error) {
	table := c.tables[tableName]
	idx := c.indexes[bestName]
	tree := c.indexTrees[bestName]
	if tree == nil {
		return nil, false, nil
	}
	parts := make([]string, bestK)
	for i := 0; i < bestK; i++ {
		col := idx.Columns[i]
		parts[i] = indexColumnKey(idx, columnByName(table, col), eqs[strings.ToLower(col)].value)
	}
	prefix := strings.Join(parts, "\x00")
	var result []string
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		result = append(result, ts.pendingIndexRows(bestName, prefix)...)
	}
	if idx.Unique && bestK == len(idx.Columns) {
		if pk, err := tree.Get([]byte(prefix)); err == nil {
			result = append(result, string(pk))
		}
		return sortedUniqueKeys(result), true, nil
	}
	iter, err := tree.Scan([]byte(prefix+"\x00"), []byte(prefix+"\x00\xff"))
	if err != nil {
		return nil, false, fmt.Errorf("failed to scan index %s: %w", bestName, err)
	}
	defer iter.Close()
	for iter.HasNext() {
		_, pk, err := iter.Next()
		if err != nil {
			return nil, false, fmt.Errorf("failed to read index %s: %w", bestName, err)
		}
		result = append(result, string(pk))
	}
	return sortedUniqueKeys(result), true, nil
}
