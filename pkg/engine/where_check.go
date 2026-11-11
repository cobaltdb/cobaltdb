package engine

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// errInvalidGroupFunction is MySQL's 1111: an aggregate in a WHERE clause.
var errInvalidGroupFunction = errors.New("Invalid use of group function") //nolint:staticcheck // MySQL's message (1111)

// checkWhereAggregates refuses a WHERE that calls an aggregate outside a
// subquery, as MySQL does (1111). Such a WHERE failed with an unrelated
// error (COUNT(*): "invalid use of star expression", SUM: "FUNCTION sum
// does not exist") or none when no row was read.
func checkWhereAggregates(where query.Expression) error {
	if where == nil {
		return nil
	}
	found := false
	walkUpsertColumns(reflect.ValueOf(&where).Elem(), func(v reflect.Value) bool {
		fc, ok := v.Interface().(*query.FunctionCall)
		if !ok || found {
			return found
		}
		if isWhereAggregate(fc) {
			found = true
			return true
		}
		return false
	})
	if found {
		return errInvalidGroupFunction
	}
	return nil
}

func isWhereAggregate(fc *query.FunctionCall) bool {
	switch strings.ToUpper(fc.Name) {
	case "COUNT", "SUM", "AVG", "GROUP_CONCAT", "JSON_ARRAYAGG", "JSON_OBJECTAGG",
		"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP",
		"BIT_AND", "BIT_OR", "BIT_XOR":
		return true
	case "MIN", "MAX":
		return len(fc.Args) == 1
	}
	return false
}

// checkDMLWhere refuses the WHERE of a single-table UPDATE or DELETE that
// names a column its table does not have, or qualifies one by another
// table, as MySQL does before reading any row (1054 "Unknown column 'x'
// in 'where clause'"). The engine only noticed such a name when it
// evaluated a row, so `DELETE FROM t WHERE typo = 1` on an empty table,
// or one whose other conditions ruled every row out first, succeeded and
// changed nothing. Subqueries are left to their own evaluation.
func (db *DB) checkDMLWhere(table, alias string, where query.Expression) error {
	if where == nil {
		return nil
	}
	if err := checkWhereAggregates(where); err != nil {
		return err
	}
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return nil //nolint:nilerr // the statement itself reports a missing table
	}
	var bad string
	visitUpsertColumns(where, func(qualifier, column string) {
		if bad != "" || strings.HasPrefix(column, "@") {
			return
		}
		if qualifier == "" {
			if i := strings.LastIndexByte(column, '.'); i > 0 {
				qualifier, column = column[:i], column[i+1:]
			}
		}
		name := column
		if qualifier != "" {
			name = qualifier + "." + column
			q := qualifier
			if i := strings.LastIndexByte(q, '.'); i >= 0 {
				q = q[i+1:] // db.table
			}
			named := table
			if alias != "" {
				named = alias // an aliased table is named by its alias only, as in MySQL
			}
			if !strings.EqualFold(q, named) {
				bad = name
				return
			}
		}
		if def.GetColumnIndex(column) < 0 {
			bad = name
		}
	})
	if bad != "" {
		return fmt.Errorf("Unknown column '%s' in 'where clause'", bad) //nolint:staticcheck // MySQL's message (1054)
	}
	return nil
}
