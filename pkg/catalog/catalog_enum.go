package catalog

import (
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ENUM columns sort by the position of their value in the declaration, as
// in MySQL: ENUM('pending','active','done') orders pending < active < done,
// not alphabetically. The values come from the declared type
// (ColumnDef.SQLType).

var enumValuesCache sync.Map // SQLType -> []string (nil: not an ENUM)

// enumValues returns the values of an ENUM type, or nil.
func enumValues(sqlType string) []string {
	if !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sqlType)), "ENUM") {
		return nil
	}
	if v, ok := enumValuesCache.Load(sqlType); ok {
		return v.([]string)
	}
	var values []string
	if open, end := strings.IndexByte(sqlType, '('), strings.LastIndexByte(sqlType, ')'); open > 0 && end > open {
		if tokens, err := query.Tokenize(sqlType[open+1 : end]); err == nil {
			for _, t := range tokens {
				if t.Type == query.TokenString {
					values = append(values, t.Literal)
				}
			}
		}
	}
	enumValuesCache.Store(sqlType, values)
	return values
}

// enumOrdinal is v's 1-based position in values (0 for a value not in it,
// MySQL's index of the empty error value).
func enumOrdinal(values []string, v interface{}) int64 {
	s, ok := toString(v)
	if !ok {
		s = ValueToStringKey(v)
	}
	for i, e := range values {
		if strings.EqualFold(e, s) {
			return int64(i + 1)
		}
	}
	return 0
}

// markEnumSelectCols records the values of result columns that are plain
// ENUM columns of table (grouped queries; markFoldingSelectColsExprs does it
// for the others).
func markEnumSelectCols(cols []selectColInfo, table *TableDef) {
	if table == nil {
		return
	}
	for i := range cols {
		ci := &cols[i]
		if ci.isAggregate || ci.isWindow || ci.hasEmbeddedAgg || ci.index < 0 || ci.index >= len(table.Columns) {
			continue
		}
		switch ci.originalExpr.(type) {
		case nil, *query.Identifier, *query.QualifiedIdentifier:
			ci.enum = enumValues(table.Columns[ci.index].SQLType)
		}
	}
}
