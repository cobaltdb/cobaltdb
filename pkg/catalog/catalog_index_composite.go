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

// compositePrefixKeysFor lists the row keys a composite index prefix lookup
// finds for where; ok is false when no index has two or more leading
// columns fixed by equalities.
func (c *Catalog) compositePrefixKeysFor(tableName string, where query.Expression, args []interface{}, eqs map[string]compositeEquality) ([]string, bool, error) {
	if len(eqs) == 0 {
		return nil, false, nil
	}
	bestName, bestK := c.compositePrefixIndexFor(tableName, eqs)
	if keys, ok, err := c.compositeRangeKeys(tableName, where, args, eqs, bestK); ok || err != nil {
		return keys, ok, err
	}
	if bestName == "" {
		return nil, false, nil
	}
	return c.compositePrefixLookup(tableName, bestName, bestK, eqs)
}

// compositeRangeKeys serves `a = ? AND b > ? [AND b < ?]` (b a text
// column, string bounds; BETWEEN too) by the range of index (a, b, ...)
// under a's prefix: `company_id = ? AND created_at >= ? AND created_at <
// ?` read every row of the company (85 ms at 50,000). It applies when its
// equality prefix is at least minK columns long; the keys are a superset
// (callers evaluate the WHERE).
func (c *Catalog) compositeRangeKeys(tableName string, where query.Expression, args []interface{}, eqs map[string]compositeEquality, minK int) ([]string, bool, error) {
	table := c.tables[tableName]
	if table == nil || where == nil || len(eqs) == 0 || !hasRangeConjunct(where) {
		return nil, false, nil
	}
	// String bounds per column: lo/hi are the bound values ("" = open).
	type bounds struct{ lo, hi string }
	ranges := map[string]*bounds{}
	str := func(e query.Expression) (string, bool) {
		v := c.extractLiteralValue(e, args)
		s, ok := v.(string)
		return s, ok
	}
	addBound := func(col string, lower bool, val string) {
		b := ranges[strings.ToLower(col)]
		if b == nil {
			b = &bounds{}
			ranges[strings.ToLower(col)] = b
		}
		if lower {
			if b.lo == "" || val > b.lo {
				b.lo = val
			}
		} else if b.hi == "" || val < b.hi {
			b.hi = val
		}
	}
	for _, cj := range andConjuncts(where) {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			id, isID := e.Left.(*query.Identifier)
			valExpr, op := e.Right, e.Operator
			if !isID {
				if id, isID = e.Right.(*query.Identifier); !isID {
					continue
				}
				valExpr = e.Left
				switch op { // flip: 5 < b is b > 5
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
			v, ok := str(valExpr)
			if !ok {
				continue
			}
			switch op {
			case query.TokenGt, query.TokenGte:
				addBound(id.Name, true, v)
			case query.TokenLt, query.TokenLte:
				addBound(id.Name, false, v)
			}
		case *query.BetweenExpr:
			id, isID := e.Expr.(*query.Identifier)
			if !isID || e.Not {
				continue
			}
			lo, ok1 := str(e.Lower)
			hi, ok2 := str(e.Upper)
			if ok1 && ok2 && !noDateBetweenBound(table, id.Name, lo, hi) {
				addBound(id.Name, true, lo)
				addBound(id.Name, false, hi)
			}
		}
	}
	if len(ranges) == 0 {
		return nil, false, nil
	}
	names := make([]string, 0, 4)
	for name, idx := range c.indexes {
		if idx.TableName == tableName {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	bestName, bestK := "", 0
	for _, name := range names {
		idx := c.indexes[name]
		if idx.Status != IndexActive || len(idx.Columns) < 2 {
			continue
		}
		k := 0
		for _, ic := range idx.Columns {
			eq, fixed := eqs[strings.ToLower(ic)]
			if !fixed || !indexServesColumn(table, idx, ic) || query.IsFunctionalKeyPart(ic) || (eq.isNull && !indexHoldsNulls(idx)) {
				break
			}
			k++
		}
		if k == 0 || k < minK || k >= len(idx.Columns) || k <= bestK {
			continue
		}
		next := columnByName(table, idx.Columns[k])
		if next == nil || next.Type != "TEXT" || columnFolds(next) || enumValues(next.SQLType) != nil || ranges[strings.ToLower(next.Name)] == nil {
			continue
		}
		bestName, bestK = name, k
	}
	if bestName == "" {
		return nil, false, nil
	}
	idx := c.indexes[bestName]
	tree := c.indexTrees[bestName]
	if tree == nil {
		return nil, false, nil
	}
	parts := make([]string, bestK)
	for i := 0; i < bestK; i++ {
		ic := idx.Columns[i]
		parts[i] = indexColumnKey(idx, columnByName(table, ic), eqs[strings.ToLower(ic)].value)
	}
	prefix := strings.Join(parts, "\x00") + "\x00"
	b := ranges[strings.ToLower(idx.Columns[bestK])]
	start := prefix + "S:" + escapeNULs(b.lo)
	end := prefix + "S;" // just past every string part
	if b.hi != "" {
		end = prefix + "S:" + escapeNULs(b.hi) + "\xff"
	}
	var result []string
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		result = append(result, ts.pendingIndexRangeRows(bestName, []byte(start), []byte(end))...)
	}
	iter, err := tree.Scan([]byte(start), []byte(end))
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

// compositePrefixIndex picks the composite index whose leading columns the
// WHERE's equalities fix the most of (two at least; a unique index fully
// covered wins a tie), with the count and the equalities; "" when none.
func (c *Catalog) compositePrefixIndex(tableName string, where query.Expression, args []interface{}) (string, int, map[string]compositeEquality) {
	if where == nil {
		return "", 0, nil
	}
	eqs := c.whereEqualities(tableName, where, args)
	name, k := c.compositePrefixIndexFor(tableName, eqs)
	return name, k, eqs
}

// compositePrefixIndexFor is compositePrefixIndex over collected equalities.
func (c *Catalog) compositePrefixIndexFor(tableName string, eqs map[string]compositeEquality) (string, int) {
	table := c.tables[tableName]
	if table == nil || len(eqs) < 2 {
		return "", 0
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
	return bestName, bestK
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

// whereEqualities collects the top-level `column = value` (and `column IS
// NULL`) conjuncts of where, values coerced to the column type.
func (c *Catalog) whereEqualities(tableName string, where query.Expression, args []interface{}) map[string]compositeEquality {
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
	return eqs
}

// compositePKKeys serves equalities on leading columns of a composite
// primary key. Rows are keyed by the joined key components, so the whole
// key is one row and a prefix is a key range of the table tree; neither
// was used: `tag_id = ?` on PRIMARY KEY (tag_id, taggable_id,
// taggable_type) read all the table's rows, and so did a lookup by the
// whole key. The keys include the transaction's own rows in the range.
func (c *Catalog) compositePKKeys(tableName string, eqs map[string]compositeEquality) ([]string, bool, error) {
	table := c.tables[tableName]
	if table == nil || len(eqs) == 0 || len(table.PrimaryKey) < 2 || table.Partition != nil {
		return nil, false, nil
	}
	parts := make([]string, 0, len(table.PrimaryKey))
	for _, pkCol := range table.PrimaryKey {
		eq, fixed := eqs[strings.ToLower(pkCol)]
		if !fixed || eq.isNull || !pkServesColumn(table, pkCol) {
			break
		}
		part, ok := formatKeyComponent(eq.value)
		if !ok {
			return nil, false, nil
		}
		parts = append(parts, escapeNULs(part))
	}
	if len(parts) == 0 {
		return nil, false, nil
	}
	key := strings.Join(parts, compositeKeySep)
	if len(parts) == len(table.PrimaryKey) {
		return []string{key}, true, nil // the row, if it exists
	}
	tree, ok := c.tableTreeForRead(tableName, c.tableTrees[tableName]).(interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Size() int
	})
	if !ok {
		return nil, false, nil
	}
	start, end := key+compositeKeySep, key+compositeKeySep+"\xff"
	keys, complete, err := tree.KeysInRange([]byte(start), []byte(end), tree.Size()/4)
	if err != nil || !complete {
		return nil, false, err // a quarter of the table or more: scan
	}
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		if own := ts.pendingTreeRangeKeys(tableName, []byte(start), []byte(end)); len(own) > 0 {
			keys = append(append([]string(nil), keys...), own...)
		}
	}
	return sortedUniqueKeys(keys), true, nil
}

// hasRangeConjunct reports a top-level <, <=, >, >= or BETWEEN conjunct.
func hasRangeConjunct(where query.Expression) bool {
	for _, cj := range andConjuncts(where) {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			switch e.Operator {
			case query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				return true
			}
		case *query.BetweenExpr:
			return true
		}
	}
	return false
}
