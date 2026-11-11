package engine

import (
	"errors"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's safe update mode (SET sql_safe_updates = 1; MySQL Workbench and
// `mysql --safe-updates` turn it on): an UPDATE or DELETE must have a LIMIT
// or a WHERE that uses a key column of each table it writes, or it fails
// with 1175 before writing anything. The switch used to be accepted and
// ignored, so a session that relied on it could update or delete every
// row of a table.

var errSafeUpdate = errors.New("You are using safe update mode and you tried to update a table without a WHERE that uses a KEY column. ") //nolint:staticcheck // MySQL's message (1175)

// safeUpdatesOn reports whether the session has safe update mode on.
func (s *Session) safeUpdatesOn() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.safeUpdates
}

// checkSafeUpdate refuses an UPDATE or DELETE that safe update mode
// forbids.
func (db *DB) checkSafeUpdate(stmt query.Statement) error {
	type target struct{ table, alias string }
	var targets []target
	var conds []query.Expression
	limited := false
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		limited = s.Limit != nil
		targets = append(targets, target{s.Table, s.Alias})
		conds = append(conds, s.Where)
		for _, set := range s.Set {
			if set.Table != "" && !strings.EqualFold(set.Table, s.Table) && !strings.EqualFold(set.Table, s.Alias) {
				targets = append(targets, target{set.Table, set.Table})
			}
		}
		for _, j := range s.Joins {
			conds = append(conds, j.Condition)
		}
	case *query.DeleteStmt:
		if s.Truncate {
			return nil // TRUNCATE is not checked (MySQL treats it as DDL)
		}
		limited = s.Limit != nil
		if !s.KeepFrom {
			targets = append(targets, target{s.Table, s.Alias})
		}
		for _, extra := range s.ExtraTargets {
			targets = append(targets, target{extra, extra})
		}
		conds = append(conds, s.Where)
		for _, j := range s.Joins {
			conds = append(conds, j.Condition)
		}
	default:
		return nil
	}
	if limited {
		return nil
	}
	for _, t := range targets {
		if !db.conditionUsesKey(t.table, t.alias, stmt, conds) {
			return errSafeUpdate
		}
	}
	return nil
}

// conditionUsesKey reports whether one of conds reads a key column of a
// table written by stmt: the first column of its primary key or of one of
// its indexes. name may be the table's name or an alias.
func (db *DB) conditionUsesKey(name, alias string, stmt query.Statement, conds []query.Expression) bool {
	table := name
	if d, ok := stmt.(*query.DeleteStmt); ok {
		for _, u := range d.Using {
			if u != nil && strings.EqualFold(u.Alias, name) && u.Name != "" {
				table = u.Name
			}
		}
		for _, j := range d.Joins {
			if j.Table != nil && strings.EqualFold(j.Table.Alias, name) && j.Table.Name != "" {
				table = j.Table.Name
			}
		}
	}
	if u, ok := stmt.(*query.UpdateStmt); ok {
		for _, j := range u.Joins {
			if j.Table != nil && strings.EqualFold(j.Table.Alias, name) && j.Table.Name != "" {
				table = j.Table.Name
			}
		}
	}
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return true // a view or a missing table: the statement reports it
	}
	keys := map[string]bool{}
	if len(def.PrimaryKey) > 0 {
		keys[strings.ToLower(def.PrimaryKey[0])] = true
	}
	for _, idx := range db.catalog.GetTableIndexes(def.Name) {
		if len(idx.Columns) > 0 {
			keys[strings.ToLower(idx.Columns[0])] = true
		}
	}
	single := true
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		single = len(s.Joins) == 0 && s.From == nil
	case *query.DeleteStmt:
		single = len(s.Joins) == 0 && len(s.Using) == 0
	}
	isKey := func(e query.Expression) bool {
		qualifier, column := columnRefParts(e)
		if column == "" || !keys[strings.ToLower(column)] {
			return false
		}
		if qualifier == "" {
			return single || def.GetColumnIndex(column) >= 0
		}
		return strings.EqualFold(qualifier, name) || strings.EqualFold(qualifier, alias) || strings.EqualFold(qualifier, table)
	}
	for _, c := range conds {
		if keyPredicate(c, isKey) {
			return true
		}
	}
	return false
}

// keyPredicate reports whether e has a predicate an index on a key column
// can serve: the column itself (not inside an expression, which MySQL
// cannot look up: WHERE a + 0 = 7) compared, in an IN list, BETWEEN, IS
// NULL or LIKE, at the top level or under AND/OR/NOT.
func keyPredicate(e query.Expression, isKey func(query.Expression) bool) bool {
	switch x := e.(type) {
	case nil:
		return false
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenAnd, query.TokenOr:
			return keyPredicate(x.Left, isKey) || keyPredicate(x.Right, isKey)
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte, query.TokenGte, query.TokenNullSafeEq:
			return isKey(x.Left) || isKey(x.Right)
		}
	case *query.UnaryExpr:
		if x.Operator == query.TokenNot {
			return keyPredicate(x.Expr, isKey)
		}
	case *query.InExpr:
		return isKey(x.Expr)
	case *query.BetweenExpr:
		return isKey(x.Expr)
	case *query.IsNullExpr:
		return isKey(x.Expr)
	case *query.LikeExpr:
		return isKey(x.Expr)
	}
	return false
}
