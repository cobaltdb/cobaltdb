package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// countIndexEquality answers COUNT(*) ... WHERE col = <value> from a
// single-column index alone: the number of index entries under the
// value's key, without reading or decoding a row (COUNT(*) WHERE status =
// 'x' fetched every matching row and evaluated the WHERE on it, ~750 ns a
// row). Index trees hold live rows only (DELETE removes their entries) and
// the caller has ruled out the transaction's pending writes to the table,
// so the entries are exactly the matching rows when the key is the value
// the column compares with: an INTEGER column and an integer, or a plain
// text column (no temporal, TIME, ENUM, SET or JSON type) and a string,
// with an index folded exactly when the column's collation folds. ok is
// false for every other shape, which keeps the general path.
func (cat *Catalog) countIndexEquality(table *TableDef, alias string, where query.Expression, args []interface{}) (int64, bool, error) {
	be, ok := where.(*query.BinaryExpr)
	if !ok || be.Operator != query.TokenEq {
		return 0, false, nil
	}
	colExpr, valExpr := be.Left, be.Right
	name := columnRefName(colExpr, table.Name, alias)
	if name == "" {
		colExpr, valExpr = be.Right, be.Left
		if name = columnRefName(colExpr, table.Name, alias); name == "" {
			return 0, false, nil
		}
	}
	var val interface{}
	switch v := valExpr.(type) {
	case *query.StringLiteral:
		if v.Hex {
			return 0, false, nil
		}
		val = v.Value
	case *query.NumberLiteral:
		if v.Value != float64(int64(v.Value)) || strings.ContainsAny(v.Raw, ".eE") {
			return 0, false, nil
		}
		val = int64(v.Value)
	case *query.PlaceholderExpr:
		if v.Index < 0 || v.Index >= len(args) {
			return 0, false, nil
		}
		val = args[v.Index]
	default:
		return 0, false, nil
	}
	col := columnByName(table, name)
	if col == nil || col.Generated != "" {
		return 0, false, nil
	}
	switch col.Type {
	case "INTEGER":
		if _, isInt := val.(int64); !isInt {
			if i, isInt := val.(int); isInt {
				val = int64(i)
			} else {
				return 0, false, nil
			}
		}
		if col.SQLType != "" && (enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil) {
			return 0, false, nil
		}
		if col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear {
			val = datetimeSearchValue(col, val) // y = 24 counts 2024
		}
	case "TEXT":
		if _, isStr := val.(string); !isStr {
			return 0, false, nil
		}
		if col.SQLType == "" || !plainTextType(col.SQLType) {
			return 0, false, nil
		}
	default:
		return 0, false, nil
	}
	idxName := cat.lookupIndexFor(table.Name, col.Name)
	idx := cat.indexes[idxName]
	if idx == nil || len(idx.Columns) != 1 || idx.Folded != columnFolds(col) {
		return 0, false, nil
	}
	keys, ok, err := cat.useIndexForExactMatch(idxName, val)
	if err != nil || !ok {
		return 0, false, err
	}
	return int64(len(keys)), true, nil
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
