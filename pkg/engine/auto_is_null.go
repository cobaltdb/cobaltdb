package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// sql_auto_is_null: with the session variable on and an AUTO_INCREMENT
// value generated earlier (LAST_INSERT_ID() > 0), a WHERE that is exactly
// `auto_col IS NULL` (NOT (auto_col IS NOT NULL) too, the column
// qualified or not) finds the row of that value, as MySQL's optimizer
// rewrites it to auto_col = LAST_INSERT_ID() (remove_eq_conds) for
// SELECTs, joins, UPDATEs and DELETEs. A condition inside AND/OR or a
// derived table is left alone, as in MySQL.

// autoIsNull reports whether the session has sql_auto_is_null on, and
// the value LAST_INSERT_ID() would return.
func (s *Session) autoIsNull() (int64, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	on, ok := s.systemVars["SQL_AUTO_IS_NULL"]
	if !ok || fmt.Sprint(on) != "1" {
		return 0, false
	}
	id, err := strconv.ParseInt(fmt.Sprint(s.systemVars["LAST_INSERT_ID"]), 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

// applyAutoIsNull rewrites stmt's WHERE for sql_auto_is_null, on a copy
// (stmt may be the statement cache's).
func (db *DB) applyAutoIsNull(ctx context.Context, sql string, stmt query.Statement) query.Statement {
	if !strings.Contains(strings.ToUpper(sql), "NULL") {
		return stmt
	}
	id, ok := sessionFrom(ctx).autoIsNull()
	if !ok {
		return stmt
	}
	switch s := stmt.(type) {
	case *query.SelectStmt:
		if w := db.autoIsNullWhere(s.Where, s.From, s.Joins, "", "", id); w != nil {
			c := *s
			c.Where = w
			return &c
		}
	case *query.UpdateStmt:
		if w := db.autoIsNullWhere(s.Where, s.From, s.Joins, s.Table, s.Alias, id); w != nil {
			c := *s
			c.Where = w
			return &c
		}
	case *query.DeleteStmt:
		if w := db.autoIsNullWhere(s.Where, nil, nil, s.Table, s.Alias, id); w != nil {
			c := *s
			c.Where = w
			return &c
		}
	}
	return stmt
}

// autoIsNullWhere is where's replacement, nil when it is no IS NULL of a
// table's AUTO_INCREMENT column.
func (db *DB) autoIsNullWhere(where query.Expression, from *query.TableRef, joins []*query.JoinClause, table, alias string, id int64) query.Expression {
	col := autoIsNullOperand(where)
	if col == nil {
		return nil
	}
	qualifier, name := "", ""
	switch c := col.(type) {
	case *query.Identifier:
		name = c.Name
	case *query.QualifiedIdentifier:
		qualifier, name = c.Table, c.Column
	default:
		return nil
	}
	type source struct{ name, alias string }
	var sources []source
	if table != "" {
		sources = append(sources, source{table, alias})
	}
	if from != nil && from.Subquery == nil && from.SubqueryStmt == nil {
		sources = append(sources, source{from.Name, from.Alias})
	}
	for _, j := range joins {
		if j != nil && j.Table != nil && j.Table.Subquery == nil && j.Table.SubqueryStmt == nil {
			sources = append(sources, source{j.Table.Name, j.Table.Alias})
		}
	}
	for _, src := range sources {
		if src.name == "" {
			continue
		}
		if qualifier != "" && !strings.EqualFold(qualifier, src.alias) && !(src.alias == "" && strings.EqualFold(qualifier, src.name)) {
			continue
		}
		def, err := db.catalog.GetTable(src.name)
		if err != nil {
			continue
		}
		for _, c := range def.Columns {
			if c.AutoIncrement && strings.EqualFold(c.Name, name) {
				return &query.BinaryExpr{Left: col, Operator: query.TokenEq, Right: &query.NumberLiteral{Value: float64(id), Raw: strconv.FormatInt(id, 10)}}
			}
		}
	}
	return nil
}

// autoIsNullOperand is the column of a WHERE that is col IS NULL or
// NOT (col IS NOT NULL).
func autoIsNullOperand(where query.Expression) query.Expression {
	switch w := where.(type) {
	case *query.IsNullExpr:
		if !w.Not {
			return w.Expr
		}
	case *query.UnaryExpr:
		if w.Operator == query.TokenNot {
			if in, ok := w.Expr.(*query.IsNullExpr); ok && in.Not {
				return in.Expr
			}
		}
	}
	return nil
}
