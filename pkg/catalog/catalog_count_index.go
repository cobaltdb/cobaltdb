package catalog

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// exactIndexEq is one exact, index-answerable `col = <non-null value>`
// predicate extracted from a WHERE clause.
type exactIndexEq struct {
	col *ColumnDef
	val interface{}
}

// extractExactIndexEquality parses a single `col = <literal|arg>` predicate
// whose value compares identically to the column's index key representation.
func extractExactIndexEquality(table *TableDef, alias string, expr query.Expression, args []interface{}) (exactIndexEq, bool) {
	be, ok := expr.(*query.BinaryExpr)
	if !ok || be.Operator != query.TokenEq {
		return exactIndexEq{}, false
	}
	colExpr, valExpr := be.Left, be.Right
	name := columnRefName(colExpr, table.Name, alias)
	if name == "" {
		colExpr, valExpr = be.Right, be.Left
		if name = columnRefName(colExpr, table.Name, alias); name == "" {
			return exactIndexEq{}, false
		}
	}
	var val interface{}
	switch v := valExpr.(type) {
	case *query.StringLiteral:
		if v.Hex {
			return exactIndexEq{}, false
		}
		val = v.Value
	case *query.NumberLiteral:
		if v.Value != float64(int64(v.Value)) || strings.ContainsAny(v.Raw, ".eE") {
			return exactIndexEq{}, false
		}
		val = int64(v.Value)
	case *query.PlaceholderExpr:
		if v.Index < 0 || v.Index >= len(args) {
			return exactIndexEq{}, false
		}
		val = args[v.Index]
	default:
		return exactIndexEq{}, false
	}
	col := columnByName(table, name)
	if col == nil || col.Generated != "" {
		return exactIndexEq{}, false
	}
	switch col.Type {
	case "INTEGER":
		if _, isInt := val.(int64); !isInt {
			if i, isInt := val.(int); isInt {
				val = int64(i)
			} else {
				return exactIndexEq{}, false
			}
		}
		if col.SQLType != "" && (enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil) {
			return exactIndexEq{}, false
		}
		if col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear {
			val = datetimeSearchValue(col, val) // y = 24 counts 2024
		}
	case "TEXT":
		if _, isStr := val.(string); !isStr {
			return exactIndexEq{}, false
		}
		if col.SQLType == "" || !plainTextType(col.SQLType) {
			return exactIndexEq{}, false
		}
	default:
		return exactIndexEq{}, false
	}
	return exactIndexEq{col: col, val: val}, true
}

// indexCompleteForPrefix reports whether idx contains an entry for every live
// row matching its first k leading columns (each constrained to non-null).
// When k == len(idx.Columns), no matching row can have NULL in any indexed
// column. When k < len(idx.Columns), trailing columns may be NULL in live rows,
// so the index is complete only if it stores NULL entries or every trailing
// column is NOT NULL / part of the primary key.
func indexCompleteForPrefix(table *TableDef, idx *IndexDef, k int) bool {
	if k >= len(idx.Columns) || indexHoldsNulls(idx) {
		return true
	}
	for _, colName := range idx.Columns[k:] {
		col := columnByName(table, colName)
		if col == nil {
			return false
		}
		if !col.NotNull && !col.PrimaryKey && !containsFold(table.PrimaryKey, col.Name) {
			return false
		}
	}
	return true
}

// countIndexEqualityIndex returns the name of the single-column or composite
// index that can answer COUNT(*)/COUNT(1) ... WHERE where purely from the
// index without touching the primary table.
func (cat *Catalog) countIndexEqualityIndex(table *TableDef, alias string, where query.Expression, args []interface{}) (string, map[string]exactIndexEq, bool) {
	conjuncts := andConjuncts(where)
	if len(conjuncts) == 0 {
		return "", nil, false
	}
	eqs := make(map[string]exactIndexEq, len(conjuncts))
	for _, cj := range conjuncts {
		eq, ok := extractExactIndexEquality(table, alias, cj, args)
		if !ok {
			return "", nil, false
		}
		lower := strings.ToLower(eq.col.Name)
		if _, dup := eqs[lower]; dup {
			// Reject duplicate column predicates (e.g. a = 1 AND a = 2).
			return "", nil, false
		}
		eqs[lower] = eq
	}

	if len(eqs) == 1 {
		for _, eq := range eqs {
			idxName := cat.lookupIndexFor(table.Name, eq.col.Name)
			idx := cat.indexes[idxName]
			if idx != nil && idx.Status == IndexActive && !idx.prefixKeyed() &&
				len(idx.Columns) == 1 && idx.Folded == columnFolds(eq.col) {
				return idxName, eqs, true
			}
		}
	}

	names := make([]string, 0, 4)
	for name, idx := range cat.indexes {
		if idx != nil && idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	wantK := len(eqs)
	for _, name := range names {
		idx := cat.indexes[name]
		if idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) < wantK {
			continue
		}
		matched := true
		for i := 0; i < wantK; i++ {
			colName := idx.Columns[i]
			if query.IsFunctionalKeyPart(colName) {
				matched = false
				break
			}
			_, ok := eqs[strings.ToLower(colName)]
			if !ok || !indexServesColumn(table, idx, colName) {
				matched = false
				break
			}
		}
		if matched && indexCompleteForPrefix(table, idx, wantK) && cat.indexTrees[name] != nil {
			return name, eqs, true
		}
	}
	return "", nil, false
}

// countIndexEquality answers COUNT(*) / COUNT(1) ... WHERE col1 = v1 [AND col2 = v2 ...]
// from a single-column or composite index alone: the number of index entries
// under the matched prefix key, without reading or decoding a single table row.
// Index trees hold live rows only (DELETE removes their entries) and the caller
// has ruled out the transaction's pending writes to the table.
func (cat *Catalog) countIndexEquality(table *TableDef, alias string, where query.Expression, args []interface{}) (int64, bool, error) {
	name, eqs, ok := cat.countIndexEqualityIndex(table, alias, where, args)
	if !ok {
		return 0, false, nil
	}
	idx := cat.indexes[name]
	if len(eqs) == 1 && len(idx.Columns) == 1 {
		for _, eq := range eqs {
			keys, found, err := cat.useIndexForExactMatch(name, eq.val)
			if err != nil || !found {
				return 0, false, err
			}
			cat.coveringScans.Add(1)
			return int64(len(keys)), true, nil
		}
	}
	tree := cat.indexTrees[name]
	if tree == nil {
		return 0, false, nil
	}
	wantK := len(eqs)
	parts := make([]string, wantK)
	for i := 0; i < wantK; i++ {
		eq := eqs[strings.ToLower(idx.Columns[i])]
		parts[i] = indexColumnKey(idx, eq.col, eq.val)
	}
	prefix := strings.Join(parts, "\x00")
	if idx.Unique && wantK == len(idx.Columns) {
		cat.coveringScans.Add(1)
		if _, err := tree.Get([]byte(prefix)); err == nil {
			return 1, true, nil
		}
		return 0, true, nil
	}
	startKey := []byte(prefix + "\x00")
	endKey := []byte(prefix + "\x00\xff")
	if ranged, ok := tree.(interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
	}); ok {
		keys, complete, err := ranged.KeysInRange(startKey, endKey, -1)
		if err == nil && complete {
			cat.coveringScans.Add(1)
			return int64(len(keys)), true, nil
		}
	}
	iter, err := tree.Scan(startKey, endKey)
	if err != nil {
		return 0, false, fmt.Errorf("failed to scan index %s: %w", name, err)
	}
	var count int64
	for iter.HasNext() {
		if _, _, err := iter.Next(); err != nil {
			iter.Close()
			return 0, false, fmt.Errorf("failed to read index %s: %w", name, err)
		}
		count++
	}
	iter.Close()
	cat.coveringScans.Add(1)
	return count, true, nil
}

// columnRefName is the column an expression names when it is a bare
// column or one qualified by the table's name or alias, else "".
func columnRefName(e query.Expression, table, alias string) string {
	switch c := e.(type) {
	case *query.Identifier:
		if strings.Contains(c.Name, ".") {
			return ""
		}
		return c.Name
	case *query.QualifiedIdentifier:
		if strings.EqualFold(c.Table, table) || (alias != "" && strings.EqualFold(c.Table, alias)) {
			return c.Column
		}
	}
	return ""
}

// plainTextType reports whether a declared type stores text compared as
// text: CHAR/VARCHAR/TEXT types, not temporal, ENUM, SET, JSON or binary.
func plainTextType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	for _, p := range []string{"VARCHAR", "CHAR", "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "NVARCHAR", "NCHAR", "CHARACTER"} {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}
