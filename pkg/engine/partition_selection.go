package engine

import (
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's partition selection, t PARTITION (p1, p2), in SELECT, UPDATE
// and DELETE limits the statement to the named partitions' rows. The
// engine adds a condition routing each row's partitioning value
// (catalog.PartitionSelection): to WHERE for the FROM table and inner
// joins, to ON for a LEFT JOIN's table, and as a derived table where
// neither keeps the meaning (RIGHT/FULL joins, USING/NATURAL joins).
// INSERT ... PARTITION is checked per row by the catalog (1748).

// mentionsPartition reports whether sql contains "partition" in any case,
// so statements without the word skip the walk.
func mentionsPartition(sql string) bool {
	const word = "partition"
	for i := 0; i+len(word) <= len(sql); i++ {
		j := 0
		for ; j < len(word); j++ {
			c := sql[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != word[j] {
				break
			}
		}
		if j == len(word) {
			return true
		}
	}
	return false
}

// applyPartitionSelection returns stmt with its partition selections
// turned into conditions (a copy; stmt is unchanged).
func (db *DB) applyPartitionSelection(stmt query.Statement) (query.Statement, error) {
	if !hasPartitionSelection(stmt) {
		return stmt, nil
	}
	cp := query.CloneStatement(stmt)
	var firstErr error
	visitQueryNodes(reflect.ValueOf(cp), map[uintptr]bool{}, func(n interface{}) {
		if firstErr != nil {
			return
		}
		var err error
		switch s := n.(type) {
		case *query.SelectStmt:
			err = db.selectPartitions(s)
		case *query.UpdateStmt:
			err = db.updatePartitions(s)
		case *query.DeleteStmt:
			err = db.deletePartitions(s)
		}
		if err != nil {
			firstErr = err
		}
	})
	if firstErr != nil {
		return nil, firstErr
	}
	return cp, nil
}

// hasPartitionSelection reports whether stmt names partitions anywhere.
func hasPartitionSelection(stmt query.Statement) bool {
	found := false
	visitQueryNodes(reflect.ValueOf(stmt), map[uintptr]bool{}, func(n interface{}) {
		switch s := n.(type) {
		case *query.TableRef:
			found = found || len(s.Partitions) > 0
		case *query.UpdateStmt:
			found = found || len(s.Partitions) > 0
		case *query.DeleteStmt:
			found = found || len(s.Partitions) > 0
		}
	})
	return found
}

// visitQueryNodes calls visit for every pointer to a query AST struct
// reachable from v (each once), parents before children. Values of other
// packages (user variable stores) are not entered.
func visitQueryNodes(v reflect.Value, seen map[uintptr]bool, visit func(interface{})) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			visitQueryNodes(v.Elem(), seen, visit)
		}
	case reflect.Pointer:
		if v.IsNil() || v.Elem().Kind() != reflect.Struct || v.Elem().Type().PkgPath() != queryPkgPath {
			return
		}
		if seen[v.Pointer()] {
			return
		}
		seen[v.Pointer()] = true
		visit(v.Interface())
		visitQueryNodes(v.Elem(), seen, visit)
	case reflect.Struct:
		if v.Type().PkgPath() != queryPkgPath {
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				visitQueryNodes(v.Field(i), seen, visit)
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.String || v.Type().Elem().Kind() == reflect.Uint8 {
			return
		}
		for i := 0; i < v.Len(); i++ {
			visitQueryNodes(v.Index(i), seen, visit)
		}
	}
}

// andExpr is a AND b, either may be nil.
func andConditions(a, b query.Expression) query.Expression {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

func refQualifier(ref *query.TableRef) string {
	if ref.Alias != "" {
		return ref.Alias
	}
	return ref.Name
}

// partitionDerived replaces ref by (SELECT * FROM table WHERE <selection>)
// under the same name.
func (db *DB) partitionDerived(ref *query.TableRef) error {
	cond, err := db.catalog.PartitionSelection(ref.Name, "", ref.Partitions)
	if err != nil || cond == nil {
		return err
	}
	alias := refQualifier(ref)
	inner := &query.SelectStmt{Columns: []query.Expression{&query.StarExpr{}}, From: &query.TableRef{Name: ref.Name}, Where: cond}
	*ref = query.TableRef{Name: alias, Alias: alias, Subquery: inner}
	return nil
}

func isOuterPreservingJoin(t query.TokenType) bool {
	return t == query.TokenRight || t == query.TokenFull
}

func (db *DB) selectPartitions(s *query.SelectStmt) error {
	keepsOthers := false // a RIGHT/FULL join NULL-extends earlier tables
	for _, j := range s.Joins {
		if j != nil && isOuterPreservingJoin(j.Type) {
			keepsOthers = true
		}
	}
	if from := s.From; from != nil && len(from.Partitions) > 0 && from.Subquery == nil && from.SubqueryStmt == nil {
		if keepsOthers {
			if err := db.partitionDerived(from); err != nil {
				return err
			}
		} else {
			cond, err := db.catalog.PartitionSelection(from.Name, refQualifier(from), from.Partitions)
			if err != nil {
				return err
			}
			s.Where = andConditions(cond, s.Where)
			from.Partitions = nil
		}
	}
	return db.joinPartitions(s.Joins, &s.Where)
}

// joinPartitions applies the partition selections of joined tables: the
// ON condition of an INNER or LEFT join, else a derived table.
func (db *DB) joinPartitions(joins []*query.JoinClause, where *query.Expression) error {
	for _, j := range joins {
		if j == nil || j.Table == nil || len(j.Table.Partitions) == 0 || j.Table.Subquery != nil || j.Table.SubqueryStmt != nil {
			continue
		}
		if j.Natural || len(j.Using) > 0 || isOuterPreservingJoin(j.Type) || (j.Condition == nil && j.Type == query.TokenLeft) {
			if err := db.partitionDerived(j.Table); err != nil {
				return err
			}
			continue
		}
		cond, err := db.catalog.PartitionSelection(j.Table.Name, refQualifier(j.Table), j.Table.Partitions)
		if err != nil {
			return err
		}
		if j.Condition != nil || j.Type == query.TokenLeft {
			j.Condition = andConditions(j.Condition, cond)
		} else {
			*where = andConditions(cond, *where)
		}
		j.Table.Partitions = nil
	}
	return nil
}

func (db *DB) updatePartitions(s *query.UpdateStmt) error {
	if len(s.Partitions) > 0 {
		q := s.Alias
		if q == "" && (s.From != nil || len(s.Joins) > 0) {
			q = s.Table
		}
		cond, err := db.catalog.PartitionSelection(s.Table, q, s.Partitions)
		if err != nil {
			return err
		}
		s.Where = andConditions(cond, s.Where)
		s.PartitionSet = s.Partitions
		s.Partitions = nil
	}
	if from := s.From; from != nil && len(from.Partitions) > 0 && from.Subquery == nil && from.SubqueryStmt == nil {
		cond, err := db.catalog.PartitionSelection(from.Name, refQualifier(from), from.Partitions)
		if err != nil {
			return err
		}
		s.Where = andConditions(cond, s.Where)
		from.Partitions = nil
	}
	return db.joinPartitions(s.Joins, &s.Where)
}

func (db *DB) deletePartitions(s *query.DeleteStmt) error {
	if len(s.Partitions) > 0 {
		q := s.Alias
		if q == "" && len(s.Using) > 0 {
			q = s.Table
		}
		cond, err := db.catalog.PartitionSelection(s.Table, q, s.Partitions)
		if err != nil {
			return err
		}
		s.Where = andConditions(cond, s.Where)
		s.Partitions = nil
	}
	joined := map[*query.TableRef]bool{}
	for _, j := range s.Joins {
		if j != nil {
			joined[j.Table] = true
		}
	}
	for _, ref := range s.Using {
		if ref == nil || joined[ref] || len(ref.Partitions) == 0 || ref.Subquery != nil || ref.SubqueryStmt != nil {
			continue
		}
		cond, err := db.catalog.PartitionSelection(ref.Name, refQualifier(ref), ref.Partitions)
		if err != nil {
			return err
		}
		s.Where = andConditions(cond, s.Where)
		ref.Partitions = nil
	}
	return db.joinPartitions(s.Joins, &s.Where)
}
