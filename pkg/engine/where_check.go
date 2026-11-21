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

// whereRef is a column reference of a WHERE: its qualifier and name.
type whereRef struct{ qualifier, column string }

// fastWhereScan walks the common node types of a WHERE without reflection
// (UPDATE/DELETE run it per statement): it collects column references and
// reports an aggregate call or a window function. ok is false when it met
// a node type it does not know, and the caller walks by reflection.
func fastWhereScan(e query.Expression, refs []whereRef) (_ []whereRef, aggregate bool, window string, ok bool) {
	ok = true
	var walk func(query.Expression)
	walk = func(e query.Expression) {
		if !ok || aggregate || window != "" {
			return
		}
		switch x := e.(type) {
		case nil, *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral,
			*query.NullLiteral, *query.PlaceholderExpr, *query.PredicateFunc:
		case *query.Identifier:
			refs = append(refs, whereRef{"", x.Name})
		case *query.QualifiedIdentifier:
			refs = append(refs, whereRef{x.Table, x.Column})
		case *query.ColumnRef:
			refs = append(refs, whereRef{x.Table, x.Column})
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.IsNullExpr:
			walk(x.Expr)
		case *query.BetweenExpr:
			walk(x.Expr)
			walk(x.Lower)
			walk(x.Upper)
		case *query.LikeExpr:
			walk(x.Expr)
			walk(x.Pattern)
			walk(x.Escape)
		case *query.InExpr:
			walk(x.Expr)
			for _, item := range x.List {
				walk(item)
			}
			// x.Subquery: left to its own evaluation
		case *query.WindowExpr:
			window = strings.ToLower(x.Function)
		case *query.FunctionCall:
			if isWhereAggregate(x) {
				aggregate = true
				return
			}
			if len(x.OrderBy) > 0 || x.Filter != nil || strings.EqualFold(x.Name, "VALUES") {
				ok = false
				return
			}
			for _, a := range x.Args {
				walk(a)
			}
		default:
			ok = false
		}
	}
	walk(e)
	return refs, aggregate, window, ok
}

// checkWhereAggregates refuses a WHERE that calls an aggregate outside a
// subquery, as MySQL does (1111), or a window function (3593; it was
// evaluated per row as if the window held only that row). Such a WHERE failed with an unrelated
// error (COUNT(*): "invalid use of star expression", SUM: "FUNCTION sum
// does not exist") or none when no row was read.
func checkWhereAggregates(where query.Expression) error {
	if where == nil {
		return nil
	}
	if _, aggregate, window, ok := fastWhereScan(where, nil); ok {
		return whereContextError(aggregate, window)
	}
	found := false
	var window string
	walkUpsertColumns(reflect.ValueOf(&where).Elem(), func(v reflect.Value) bool {
		if found || window != "" {
			return true
		}
		if we, ok := v.Interface().(*query.WindowExpr); ok {
			window = strings.ToLower(we.Function)
			return true
		}
		fc, ok := v.Interface().(*query.FunctionCall)
		if !ok {
			return false
		}
		if isWhereAggregate(fc) {
			found = true
			return true
		}
		return false
	})
	return whereContextError(found, window)
}

// whereContextError is the error for an aggregate or window function found
// in a WHERE.
func whereContextError(aggregate bool, window string) error {
	if window != "" {
		// MySQL's 3593, its stray closing quote included.
		return fmt.Errorf("You cannot use the window function '%s' in this context.'", window) //nolint:staticcheck // MySQL's message (3593)
	}
	if aggregate {
		return errInvalidGroupFunction
	}
	return nil
}

func isWhereAggregate(fc *query.FunctionCall) bool {
	switch strings.ToUpper(fc.Name) {
	case "COUNT", "SUM", "AVG", "GROUP_CONCAT", "JSON_ARRAYAGG", "JSON_OBJECTAGG",
		"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP",
		"BIT_AND", "BIT_OR", "BIT_XOR", "ST_COLLECT":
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
	return db.checkDMLColumns(table, alias, where, "where clause")
}

// checkDMLSet does checkDMLWhere's checks for an UPDATE's SET values
// (MySQL's clause name 'field list'), after the WHERE as MySQL does:
// `UPDATE t SET a = typo + 1 WHERE <no row>` succeeded.
func (db *DB) checkDMLSet(table, alias string, set []*query.SetClause) error {
	for _, sc := range set {
		if err := db.checkDMLColumns(table, alias, sc.Value, "field list"); err != nil {
			return err
		}
	}
	return nil
}

// checkDMLColumns checks the column references, aggregates and window
// functions of one clause of a single-table UPDATE or DELETE.
func (db *DB) checkDMLColumns(table, alias string, where query.Expression, clause string) error {
	if where == nil {
		return nil
	}
	refs, aggregate, window, ok := fastWhereScan(where, nil)
	if ok {
		if err := whereContextError(aggregate, window); err != nil {
			return err
		}
	} else {
		if err := checkWhereAggregates(where); err != nil {
			return err
		}
		refs = refs[:0]
		visitUpsertColumns(where, func(qualifier, column string) {
			refs = append(refs, whereRef{qualifier, column})
		})
	}
	if len(refs) == 0 {
		return nil
	}
	var bad string
	for _, ref := range refs {
		qualifier, column := ref.qualifier, ref.column
		if strings.HasPrefix(column, "@") {
			continue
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
				break
			}
		}
		if exists, found := db.catalog.ColumnExists(table, column); !found {
			return nil // the statement itself reports a missing table
		} else if !exists {
			bad = name
			break
		}
	}
	if bad != "" {
		return fmt.Errorf("Unknown column '%s' in '%s'", bad, clause) //nolint:staticcheck // MySQL's message (1054)
	}
	return nil
}
