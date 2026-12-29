package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Updatable views. MySQL writes through a view whose rows map one to one to
// rows of a single base table: INSERT, UPDATE and DELETE naming such a view
// run against the base table, with the view's columns mapped to the base
// columns they select and the view's WHERE added, so only rows the view
// shows are changed. A view qualifies when it reads one base table (or
// another such view) without joins, grouping, aggregates, DISTINCT, LIMIT
// or set operations. Writing a column that is an expression in the view
// fails (MySQL's 1348), as does any write through a view that does not
// qualify (1288 / 1471). Such statements used to fail with "Table ...
// doesn't exist".

// viewTarget is the base table a write through a view reaches.
type viewTarget struct {
	table string
	alias string
	where query.Expression
	// columns maps a view column (lower case) to its base column, or to ""
	// when the view computes it; exprs holds those computations, over the
	// base table.
	columns map[string]string
	exprs   map[string]query.Expression
	order   []string // the view's columns in order
	// check is the condition rows written through the view must satisfy
	// (the WHERE of every view in the chain), when one of them was
	// created WITH CHECK OPTION; view names that view.
	check query.Expression
	view  string
}

// resolveViewTarget follows a chain of updatable views from name to its
// base table. ok is false when name is a table or no view.
func (db *DB) resolveViewTarget(name, verb string) (*viewTarget, bool, error) {
	if _, found := db.catalog.ColumnExists(name, ""); found {
		return nil, false, nil // a table (checked without copying its definition: every write asks)
	}
	view, err := db.catalog.GetView(name)
	if err != nil || view == nil {
		return nil, false, nil //nolint:nilerr // no view: the statement reports the missing table
	}
	var target *viewTarget
	var checks []viewCheckPart // each view's WHERE, outermost first
	for depth := 0; ; depth++ {
		if depth > 32 {
			return nil, true, viewNotUpdatable(name, verb)
		}
		if db.catalog.ViewIsTemptable(name) {
			// ALGORITHM=TEMPTABLE views are never written through (1288).
			return nil, true, viewNotUpdatable(name, verb)
		}
		step, err := viewStep(name, verb, view)
		if err != nil {
			return nil, true, err
		}
		mode := db.catalog.ViewCheckOption(name)
		if target == nil {
			target = step
			target.view = name
			checks = append(checks, viewCheckPart{where: step.where, mode: mode})
		} else {
			// The outer view's columns read this view's columns; a star
			// of the outer view stands for the inner view's columns.
			innerName := target.table
			for i := range checks {
				checks[i].where = rewriteViewColumns(checks[i].where, step, []string{innerName, target.alias})
			}
			checks = append(checks, viewCheckPart{where: step.where, mode: mode})
			if len(target.order) == 1 && target.order[0] == "*" {
				target.order, target.columns, target.exprs = step.order, step.columns, step.exprs
			} else {
				for col, e := range target.exprs {
					target.exprs[col] = rewriteViewColumns(e, step, []string{innerName})
				}
				for col, inner := range target.columns {
					if inner == "" {
						continue
					}
					base, _ := step.baseColumn(inner)
					target.columns[col] = base
					if base == "" {
						target.exprs[col] = step.exprs[strings.ToLower(inner)]
					}
				}
			}
			target.where = andExprs(step.where, rewriteViewColumns(target.where, step, []string{innerName, target.alias}))
			target.table, target.alias = step.table, step.alias
		}
		if _, err := db.catalog.GetTable(target.table); err == nil {
			target.check = viewCheckCondition(checks)
			if len(target.order) == 0 || (len(target.order) == 1 && target.order[0] == "*") {
				def, _ := db.catalog.GetTable(target.table)
				target.order = target.order[:0]
				for _, c := range def.Columns {
					if c.Hidden || c.Invisible {
						continue
					}
					lc := strings.ToLower(c.Name)
					target.order = append(target.order, lc)
					target.columns[lc] = c.Name
				}
			}
			return target, true, nil
		}
		next, err := db.catalog.GetView(target.table)
		if err != nil || next == nil {
			return nil, true, fmt.Errorf("table '%s' not found", target.table)
		}
		name, view = target.table, next
	}
}

// viewCheckPart is one view's WHERE (over the base table's columns) and
// its check option ("CASCADED", "LOCAL" or "").
type viewCheckPart struct {
	where query.Expression
	mode  string
}

// viewCheckCondition is the condition rows written through a chain of
// views must meet, nil when no view has a check option: a view WITH
// CASCADED CHECK OPTION checks its WHERE and every view below it, one WITH
// LOCAL CHECK OPTION its own WHERE, and a view without one only what a
// CASCADED view above it asks (MySQL's rules; every view's WHERE was
// checked as soon as one of them had a check option).
func viewCheckCondition(parts []viewCheckPart) query.Expression {
	var check query.Expression
	any, cascade := false, false
	for _, p := range parts {
		if p.mode != "" {
			any = true
		}
		if (cascade || p.mode != "") && p.where != nil {
			check = andExprs(check, p.where)
		}
		if p.mode == "CASCADED" {
			cascade = true
		}
	}
	if !any {
		return nil
	}
	if check == nil {
		return &query.BooleanLiteral{Value: true}
	}
	return check
}

// viewNotUpdatable is MySQL's error for a view a statement cannot write
// through: 1471 "not insertable-into" for INSERT, else 1288.
func viewNotUpdatable(name, verb string) error {
	if verb == "INSERT" {
		return fmt.Errorf("The target table %s of the INSERT is not insertable-into", name) //nolint:staticcheck // MySQL's message (1471)
	}
	return fmt.Errorf("The target table %s of the %s is not updatable", name, verb) //nolint:staticcheck // MySQL's message (1288)
}

// viewStep maps one view onto the table or view it reads.
func viewStep(name, verb string, view *query.SelectStmt) (*viewTarget, error) {
	notUpdatable := viewNotUpdatable(name, verb)
	if verb == "DELETE" && len(view.Joins) > 0 {
		notUpdatable = fmt.Errorf("Can not delete from join view '%s'", name) //nolint:staticcheck // MySQL's message (1395)
	}
	from := view.From
	if from == nil || from.Name == "" || from.Subquery != nil || from.SubqueryStmt != nil || from.JoinGroup != nil ||
		from.JSONTable != nil || len(view.Joins) > 0 || len(view.GroupBy) > 0 || view.Having != nil ||
		view.Distinct || view.Limit != nil || view.Offset != nil || len(view.Columns) == 0 {
		return nil, notUpdatable
	}
	// Window functions, and subqueries MySQL does not merge, refuse writes
	// (they went through to the base table).
	if every, insertDelete := query.ViewWriteBlockers(view); every || (insertDelete && verb != "UPDATE") {
		return nil, notUpdatable
	}
	t := &viewTarget{table: from.Name, alias: from.Alias, where: view.Where, columns: map[string]string{}, exprs: map[string]query.Expression{}}
	for _, item := range view.Columns {
		expr, alias := item, ""
		if a, ok := item.(*query.AliasExpr); ok {
			expr, alias = a.Expr, a.Alias
		}
		if hasAggregateCall(expr) {
			return nil, notUpdatable
		}
		if star, ok := expr.(*query.StarExpr); ok {
			if alias != "" || (star.Table != "" && !strings.EqualFold(star.Table, from.Name) && !strings.EqualFold(star.Table, from.Alias)) {
				return nil, notUpdatable
			}
			t.order = append(t.order, "*")
			continue
		}
		base := ""
		switch c := expr.(type) {
		case *query.Identifier:
			base = c.Name
		case *query.QualifiedIdentifier:
			base = c.Column
		}
		name := alias
		if name == "" {
			name = base
		}
		if name == "" {
			continue // an unnamed expression column cannot be named in a write
		}
		lc := strings.ToLower(name)
		t.columns[lc] = base
		if base == "" {
			t.exprs[lc] = expr
		}
		t.order = append(t.order, lc)
	}
	if len(t.order) > 1 {
		for _, c := range t.order {
			if c == "*" {
				return nil, notUpdatable // a star among other items
			}
		}
	}
	return t, nil
}

// baseColumn maps a view column name to its base column; ok is false for a
// column the view does not have, and base is "" for one it computes.
func (t *viewTarget) baseColumn(col string) (string, bool) {
	if len(t.order) == 1 && t.order[0] == "*" {
		return col, true
	}
	base, ok := t.columns[strings.ToLower(col)]
	return base, ok
}

// rewriteViewDML returns stmt with a view target replaced by its base
// table, or stmt itself when it writes a table.
func (db *DB) rewriteViewDML(ctx context.Context, stmt query.Statement, args []interface{}) (query.Statement, error) {
	switch s := stmt.(type) {
	case *query.InsertStmt:
		if db.catalog.HasInsteadOfTrigger(s.Table, "INSERT") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		if out, ok, err := db.joinViewInsert(s); ok {
			return out, err
		}
		t, isView, err := db.resolveViewTarget(s.Table, "INSERT")
		if err != nil || !isView {
			return stmt, err
		}
		out, err := db.viewInsert(s, t)
		if err != nil {
			return out, err
		}
		// MySQL reports a value's error, then the check option, then a
		// REPLACE of a row the view hides.
		if t.check != nil {
			if out, err = db.checkViewInsert(ctx, out.(*query.InsertStmt), t, args); err != nil {
				return nil, err
			}
		}
		if s.ConflictAction == query.ConflictReplace {
			if err := db.checkViewReplace(ctx, out.(*query.InsertStmt), t, args); err != nil {
				return nil, err
			}
		}
		return out, nil
	case *query.UpdateStmt:
		if s.From != nil {
			return stmt, nil
		}
		if len(s.Joins) > 0 {
			return db.rewriteMultiTableViewUpdate(ctx, s, args)
		}
		if db.catalog.HasInsteadOfTrigger(s.Table, "UPDATE") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		if out, ok, err := db.joinViewUpdate(s); ok {
			return out, err
		}
		t, isView, err := db.resolveViewTarget(s.Table, "UPDATE")
		if err != nil || !isView {
			return stmt, err
		}
		out, err := viewUpdate(s, t)
		if err != nil || t.check == nil {
			return out, err
		}
		return out, db.checkViewUpdate(ctx, out.(*query.UpdateStmt), t, args)
	case *query.DeleteStmt:
		if s.Truncate {
			return stmt, nil
		}
		if len(s.Using) > 0 || len(s.Joins) > 0 || len(s.ExtraTargets) > 0 {
			return db.rewriteMultiTableViewDelete(s)
		}
		if db.catalog.HasInsteadOfTrigger(s.Table, "DELETE") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		t, isView, err := db.resolveViewTarget(s.Table, "DELETE")
		if err != nil || !isView {
			return stmt, err
		}
		return viewDelete(s, t)
	}
	return stmt, nil
}

func (db *DB) viewInsert(s *query.InsertStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	cp.Table = t.table
	names := s.Columns
	if len(names) == 0 {
		names = t.order
	}
	cols := make([]string, len(names))
	for i, n := range names {
		base, ok := t.baseColumn(n)
		if !ok {
			return nil, fmt.Errorf("Unknown column '%s' in 'field list'", n) //nolint:staticcheck // MySQL's message (1054)
		}
		if base == "" {
			return nil, fmt.Errorf("Column '%s' is not updatable", n) //nolint:staticcheck // MySQL's message (1348)
		}
		cols[i] = base
	}
	seen := map[string]bool{}
	for _, c := range t.order {
		base, _ := t.baseColumn(c)
		if seen[strings.ToLower(base)] {
			base = "" // one base column under two names: not insertable either
		}
		seen[strings.ToLower(base)] = true
		if base == "" {
			// A view computing a column takes no INSERT (MySQL's 1471);
			// naming that column is 1348, checked above.
			return nil, fmt.Errorf("The target table %s of the INSERT is not insertable-into", s.Table) //nolint:staticcheck // MySQL's message (1471)
		}
	}
	cp.Columns = cols
	if cp.OnConflict != nil {
		oc := *cp.OnConflict
		oc.DoUpdate = make([]*query.SetClause, len(cp.OnConflict.DoUpdate))
		for i, set := range cp.OnConflict.DoUpdate {
			base, ok := t.baseColumn(set.Column)
			if set.Table != "" && !strings.EqualFold(set.Table, s.Table) {
				ok = false
			}
			if !ok {
				name := set.Column
				if set.Table != "" {
					name = set.Table + "." + name
				}
				return nil, fmt.Errorf("Unknown column '%s' in 'field list'", name) //nolint:staticcheck // MySQL's message (1054)
			}
			if base == "" {
				return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
			}
			c := *set
			c.Table, c.Column = "", base
			c.Value = rewriteValuesArgs(rewriteViewColumns(set.Value, t, []string{s.Table}), t)
			oc.DoUpdate[i] = &c
		}
		cp.OnConflict = &oc
	}
	return &cp, nil
}

// rewriteValuesArgs maps the view columns VALUES(col) names in an ON
// DUPLICATE KEY UPDATE value to their base columns (e is a copy).
func rewriteValuesArgs(e query.Expression, t *viewTarget) query.Expression {
	if e == nil {
		return nil
	}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			if fc, ok := v.Interface().(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "VALUES") && len(fc.Args) == 1 {
				if id, ok := fc.Args[0].(*query.Identifier); ok {
					if base, ok := t.baseColumn(id.Name); ok && base != "" {
						fc.Args[0] = &query.Identifier{Name: base}
					}
				}
				return
			}
			if _, isSelect := v.Interface().(*query.SelectStmt); isSelect {
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(e))
	return e
}

func viewUpdate(s *query.UpdateStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	qualifiers := []string{s.Table, s.Alias}
	cp.Table, cp.Alias = t.table, t.alias
	cp.Set = make([]*query.SetClause, len(s.Set))
	for i, set := range s.Set {
		base, ok := t.baseColumn(set.Column)
		if !ok {
			return nil, fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
		if base == "" {
			return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
		}
		c := *set
		c.Column, c.Table = base, ""
		c.Value = rewriteViewColumns(set.Value, t, qualifiers)
		cp.Set[i] = &c
	}
	cp.Where = andExprs(t.where, rewriteViewColumns(s.Where, t, qualifiers))
	cp.OrderBy = rewriteViewOrderBy(s.OrderBy, t, qualifiers)
	return &cp, nil
}

func viewDelete(s *query.DeleteStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	qualifiers := []string{s.Table, s.Alias}
	cp.Table, cp.Alias = t.table, t.alias
	cp.Where = andExprs(t.where, rewriteViewColumns(s.Where, t, qualifiers))
	cp.OrderBy = rewriteViewOrderBy(s.OrderBy, t, qualifiers)
	return &cp, nil
}

func rewriteViewOrderBy(orderBy []*query.OrderByExpr, t *viewTarget, qualifiers []string) []*query.OrderByExpr {
	if len(orderBy) == 0 {
		return orderBy
	}
	out := make([]*query.OrderByExpr, len(orderBy))
	for i, ob := range orderBy {
		c := *ob
		c.Expr = rewriteViewColumns(ob.Expr, t, qualifiers)
		out[i] = &c
	}
	return out
}

// andExprs is a AND b, either side possibly absent.
func andExprs(a, b query.Expression) query.Expression {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

// rewriteViewColumns returns a copy of e with each reference to a view
// column (unqualified, or qualified by one of qualifiers) replaced by its
// base column, qualified by the base table's alias when it has one.
func rewriteViewColumns(e query.Expression, t *viewTarget, qualifiers []string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		qualifier, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" {
			return false
		}
		if qualifier != "" {
			matched := false
			for _, q := range qualifiers {
				if q != "" && strings.EqualFold(q, qualifier) {
					matched = true
				}
			}
			if !matched {
				return true
			}
		}
		base, ok := t.baseColumn(column)
		if !ok || !v.CanSet() {
			return true
		}
		if base == "" {
			// A computed view column reads as its expression.
			if e, has := t.exprs[strings.ToLower(column)]; has {
				e = query.CloneExpression(e)
				v.Set(reflect.ValueOf(&e).Elem())
			}
			return true
		}
		var ref query.Expression = &query.Identifier{Name: base}
		if t.alias != "" {
			ref = &query.QualifiedIdentifier{Table: t.alias, Column: base}
		}
		v.Set(reflect.ValueOf(&ref).Elem())
		return true
	})
	return holder.E
}

// aggregateNames are the aggregate functions a view may not compute when
// written through.
var aggregateNames = map[string]bool{
	"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true, "GROUP_CONCAT": true,
	"STD": true, "STDDEV": true, "STDDEV_POP": true, "STDDEV_SAMP": true, "VARIANCE": true,
	"VAR_POP": true, "VAR_SAMP": true, "BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
	"JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true, "ST_COLLECT": true,
}

// hasAggregateCall reports whether e calls an aggregate function.
func hasAggregateCall(e query.Expression) bool {
	found := false
	walkUpsertColumns(reflect.ValueOf(&e).Elem(), func(v reflect.Value) bool {
		if fc, ok := v.Interface().(*query.FunctionCall); ok && aggregateNames[strings.ToUpper(fc.Name)] {
			found = true
		}
		return false
	})
	return found
}

// errCheckOption is MySQL's 1369 for a row a WITH CHECK OPTION view would
// not show.
func errCheckOption(view string) error {
	return fmt.Errorf("CHECK OPTION failed '%s'", view) //nolint:staticcheck // MySQL's message (1369)
}

// checkViewInsert refuses an INSERT through a WITH CHECK OPTION view whose
// rows the view would not show; INSERT ... SELECT is materialized first.
func (db *DB) checkViewInsert(ctx context.Context, s *query.InsertStmt, t *viewTarget, args []interface{}) (query.Statement, error) {
	def, err := db.catalog.GetTable(t.table)
	if err != nil {
		return s, nil //nolint:nilerr // the INSERT reports the missing table
	}
	if s.Select != nil {
		rows, err := db.query(ctx, "", s.Select, args)
		if err != nil {
			return nil, err
		}
		var values [][]query.Expression
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				_ = rows.Close()
				return nil, err
			}
			row := make([]query.Expression, len(vals))
			for i, v := range vals {
				row[i] = valueToLiteralExpr(v)
			}
			values = append(values, row)
		}
		_ = rows.Close()
		cp := *s
		cp.Select, cp.Values = nil, values
		s = &cp
		if len(values) == 0 {
			return s, nil
		}
	}
	ignore := s.ConflictAction == query.ConflictIgnore
	odku := s.OnConflict != nil && s.OnConflict.DuplicateKey && len(s.OnConflict.DoUpdate) > 0
	var keys [][]string
	var colPos map[string]int
	var alias upsertAlias
	q := qualifierOf(t.table, t.alias)
	from := &query.TableRef{Name: t.table, Alias: t.alias}
	if odku {
		keys = db.tableUniqueKeys(def)
		colPos = map[string]int{}
		for i, col := range s.Columns {
			colPos[strings.ToLower(col)] = i
		}
		alias = newUpsertAlias(s.OnConflict)
	}
	var kept [][]query.Expression
	var prior []map[string]query.Expression // the rows checked before, as stored
	for _, row := range s.Values {
		known := map[string]query.Expression{}
		for i, col := range s.Columns {
			if i < len(row) {
				known[strings.ToLower(col)] = row[i]
			}
		}
		if len(s.Columns) == 0 {
			for i, c := range def.Columns {
				if i < len(row) {
					known[strings.ToLower(c.Name)] = row[i]
				}
			}
		}
		for _, c := range def.Columns {
			lc := strings.ToLower(c.Name)
			if e, ok := known[lc]; ok {
				if _, isDefault := e.(*query.DefaultExpr); !isDefault {
					continue
				}
			}
			known[lc] = columnDefaultExpr(c.Default)
		}
		storedValues(def, known)
		ok, err := db.conditionHolds(ctx, substituteColumns(t.check, known, t.alias, t.table), args)
		if err != nil {
			return nil, err
		}
		if !ok {
			if !ignore {
				if refusedValue(def, known) {
					return s, nil // the INSERT reports the value's error first, as MySQL does
				}
				if !odku {
					// MySQL checks each row just before writing it: an
					// earlier row's error comes first.
					first, err := db.earlierRowFails(ctx, def, prior, from, q, args)
					if err != nil {
						return nil, err
					}
					if first {
						return s, nil
					}
				}
				return nil, errCheckOption(t.view)
			}
			continue // INSERT IGNORE skips the row, as MySQL does
		}
		if odku {
			// A row that meets a duplicate key updates it: MySQL checks
			// the proposed row, then the updated one.
			if match := rowKeyMatch(keys, known, q); match != nil {
				dup, err := db.probeRows(ctx, from, match, args)
				if err != nil {
					return nil, err
				}
				if dup {
					after := t.check
					var unchanged query.Expression
					for i := len(s.OnConflict.DoUpdate) - 1; i >= 0; i-- {
						set := s.OnConflict.DoUpdate[i]
						v, err := substituteUpsertValuesExpr(set.Value, colPos, row, alias)
						if err != nil {
							return s, nil //nolint:nilerr // the INSERT reports it
						}
						after = substituteColumns(after, map[string]query.Expression{strings.ToLower(set.Column): storedSetValue(def, set.Column, v)}, t.alias, t.table)
						var stored, value query.Expression = &query.QualifiedIdentifier{Table: q, Column: set.Column}, v
						if characterColumn(def, set.Column) {
							// MySQL compares the records' bytes: 'a' to 'A'
							// is a change under a case-insensitive collation.
							stored = &query.FunctionCall{Name: query.CollateFunction, Args: []query.Expression{stored, &query.StringLiteral{Value: "binary"}}}
							value = &query.FunctionCall{Name: query.CollateFunction, Args: []query.Expression{value, &query.StringLiteral{Value: "binary"}}}
						}
						unchanged = andExprs(unchanged, &query.BinaryExpr{Left: stored, Operator: query.TokenNullSafeEq, Right: value})
					}
					notAfter := &query.UnaryExpr{Operator: query.TokenNot, Expr: &query.FunctionCall{Name: "IFNULL", Args: []query.Expression{after, &query.NumberLiteral{Value: 0, Raw: "0"}}}}
					// An update that changes nothing is not checked (MySQL
					// skips the write when the records compare equal).
					changed := &query.UnaryExpr{Operator: query.TokenNot, Expr: unchanged}
					failed, err := db.probeRows(ctx, from, andExprs(match, andExprs(notAfter, changed)), args)
					if err != nil {
						return nil, err
					}
					if failed && !ignore {
						set := map[string]query.Expression{}
						for _, a := range s.OnConflict.DoUpdate {
							set[strings.ToLower(a.Column)] = a.Value
						}
						if refusedValue(def, known) || refusedValue(def, set) {
							// The proposed row's values are converted
							// before the duplicate is met, then the
							// update's: either error comes first.
							return s, nil
						}
						return nil, errCheckOption(t.view)
					}
				}
			}
		}
		kept = append(kept, row)
		prior = append(prior, known)
	}
	if !ignore || len(kept) == len(s.Values) {
		return s, nil
	}
	cp := *s
	cp.Values = kept
	if len(kept) == 0 {
		// Every row was skipped: an INSERT of a SELECT that returns no row.
		n := len(s.Columns)
		if n == 0 {
			n = len(def.Columns)
		}
		cols := make([]query.Expression, n)
		for i := range cols {
			cols[i] = &query.NullLiteral{}
		}
		cp.Values = nil
		cp.Select = &query.SelectStmt{Columns: cols, Where: &query.BooleanLiteral{Value: false}}
	}
	return &cp, nil
}

// checkViewUpdate refuses an UPDATE through a WITH CHECK OPTION view that
// would leave a row the view no longer shows: no row the UPDATE matches
// may fail the view's condition once SET is applied (assignments in order,
// each reading the ones before it).
func (db *DB) checkViewUpdate(ctx context.Context, s *query.UpdateStmt, t *viewTarget, args []interface{}) error {
	def, _ := db.catalog.GetTable(t.table)
	after := t.check
	for i := len(s.Set) - 1; i >= 0; i-- {
		set := s.Set[i]
		after = substituteColumns(after, map[string]query.Expression{strings.ToLower(set.Column): storedSetValue(def, set.Column, set.Value)}, t.alias, t.table)
	}
	if s.Ignore {
		// UPDATE IGNORE leaves the rows the change would take out of the
		// view, as MySQL does.
		s.Where = andExprs(s.Where, &query.FunctionCall{Name: "IFNULL", Args: []query.Expression{after, &query.NumberLiteral{Value: 0, Raw: "0"}}})
		return nil
	}
	from := &query.TableRef{Name: t.table, Alias: t.alias}
	notAfter := &query.UnaryExpr{Operator: query.TokenNot, Expr: &query.FunctionCall{Name: "IFNULL", Args: []query.Expression{after, &query.NumberLiteral{Value: 0, Raw: "0"}}}}
	probe := &query.SelectStmt{
		Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
		From:    from,
		Where:   andExprs(s.Where, notAfter),
		Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
	}
	limited := len(s.OrderBy) > 0 || s.Limit != nil
	if limited {
		// ORDER BY ... LIMIT picks the rows changed: probe those, each
		// reporting whether the change takes it out of the view.
		probe.Columns = []query.Expression{notAfter}
		probe.Where = s.Where
		probe.OrderBy = s.OrderBy
		probe.Limit = s.Limit
	}
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return err
	}
	defer rows.Close()
	failed := false
	for rows.Next() {
		if !limited {
			failed = true
			break
		}
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			return err
		}
		switch x := v.(type) {
		case bool:
			failed = x
		case nil:
		default:
			failed = fmt.Sprint(x) != "0"
		}
		if failed {
			break
		}
	}
	if failed {
		if def, derr := db.catalog.GetTable(t.table); derr == nil {
			set := map[string]query.Expression{}
			for _, a := range s.Set {
				set[strings.ToLower(a.Column)] = a.Value
			}
			if refusedValue(def, set) {
				return nil // the UPDATE reports the value's error first, as MySQL does
			}
		}
		return errCheckOption(t.view)
	}
	return nil
}

// literalValue is the value of a string (not hex) or number literal.
func literalValue(e query.Expression) (interface{}, bool) {
	switch lit := e.(type) {
	case *query.StringLiteral:
		if !lit.Hex {
			return lit.Value, true
		}
	case *query.NumberLiteral:
		return lit.Value, true
	}
	return nil, false
}

// storedValues replaces the literals among values (by lower-case column
// name) by the values their columns store, as a view's check option
// reads the row written (2.5 into an INT column is 3).
func storedValues(def *catalog.TableDef, values map[string]query.Expression) {
	for i := range def.Columns {
		col := &def.Columns[i]
		lc := strings.ToLower(col.Name)
		v, ok := literalValue(values[lc])
		if !ok {
			continue
		}
		if stored, ok := catalog.ColumnWriteValue(col, v); ok {
			values[lc] = valueToLiteralExpr(stored)
		}
	}
}

// checkViewReplace refuses a REPLACE through a view whose rows would
// replace a row the view does not show (MySQL's 3059, with or without a
// check option): a row of the base table holding one of the written
// rows' primary or unique key values and failing the view's WHERE.
func (db *DB) checkViewReplace(ctx context.Context, s *query.InsertStmt, t *viewTarget, args []interface{}) error {
	if t.where == nil || s.Select != nil {
		return nil
	}
	def, err := db.catalog.GetTable(t.table)
	if err != nil {
		return nil //nolint:nilerr // the REPLACE reports the missing table
	}
	keys := db.tableUniqueKeys(def)
	q := qualifierOf(t.table, t.alias)
	var any query.Expression
	for _, row := range s.Values {
		known := map[string]query.Expression{}
		for i, col := range s.Columns {
			if i < len(row) {
				known[strings.ToLower(col)] = row[i]
			}
		}
		if refusedValue(def, known) {
			return nil // the REPLACE reports the value's error first
		}
		storedValues(def, known)
		if match := rowKeyMatch(keys, known, q); match != nil {
			if any == nil {
				any = match
			} else {
				any = &query.BinaryExpr{Left: any, Operator: query.TokenOr, Right: match}
			}
		}
	}
	if any == nil {
		return nil
	}
	notShown := &query.UnaryExpr{Operator: query.TokenNot, Expr: &query.FunctionCall{Name: "IFNULL", Args: []query.Expression{t.where, &query.NumberLiteral{Value: 0, Raw: "0"}}}}
	probe := &query.SelectStmt{
		Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
		From:    &query.TableRef{Name: t.table, Alias: t.alias},
		Where:   andExprs(any, notShown),
		Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
	}
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return errors.New("REPLACE cannot be executed as it requires deleting rows that are not in the view") //nolint:staticcheck // MySQL's message (3059)
	}
	return nil
}

// tableUniqueKeys lists def's primary key and unique indexes' columns.
func (db *DB) tableUniqueKeys(def *catalog.TableDef) [][]string {
	var keys [][]string
	if len(def.PrimaryKey) > 0 {
		keys = append(keys, def.PrimaryKey)
	}
	for _, idx := range db.catalog.GetTableIndexes(def.Name) {
		if idx.Unique {
			keys = append(keys, idx.Columns)
		}
	}
	return keys
}

// storedSetValue is the value a SET of column to v stores, which a view's
// check reads (a = 2.5 of an INT column is 3): a literal converted as the
// column stores it, a computed value of an integer column rounded
// (VALUES(a) + 1.6), anything else as given.
func storedSetValue(def *catalog.TableDef, column string, v query.Expression) query.Expression {
	if def == nil {
		return v
	}
	lc := strings.ToLower(column)
	vals := map[string]query.Expression{lc: v}
	storedValues(def, vals)
	if _, literal := literalValue(v); !literal && integerColumn(def, column) {
		return &query.FunctionCall{Name: "ROUND", Args: []query.Expression{v}}
	}
	return vals[lc]
}

// integerColumn reports a column of def with integer storage.
func integerColumn(def *catalog.TableDef, column string) bool {
	for _, c := range def.Columns {
		if strings.EqualFold(c.Name, column) {
			return strings.EqualFold(c.Type, "INTEGER")
		}
	}
	return false
}

// characterColumn reports a CHAR, VARCHAR or TEXT column of def.
func characterColumn(def *catalog.TableDef, column string) bool {
	for _, c := range def.Columns {
		if strings.EqualFold(c.Name, column) {
			switch hintBase(declaredHint(c.SQLType)) {
			case "VARCHAR", "CHAR", "DECLTEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT":
				return true
			}
			return false
		}
	}
	return false
}

// rowKeyMatch is the condition finding the rows (qualified by q) holding
// one of keys' values among a row's literal values (by lower-case column
// name), nil when no key is given whole and non-NULL.
func rowKeyMatch(keys [][]string, known map[string]query.Expression, q string) query.Expression {
	var any query.Expression
	for _, key := range keys {
		var match query.Expression
		for _, col := range key {
			e, ok := known[strings.ToLower(col)]
			if _, isNull := e.(*query.NullLiteral); !ok || isNull {
				match = nil
				break
			}
			if _, lit := literalValue(e); !lit {
				match = nil
				break
			}
			match = andExprs(match, &query.BinaryExpr{Left: &query.QualifiedIdentifier{Table: q, Column: col}, Operator: query.TokenEq, Right: e})
		}
		if match == nil {
			continue
		}
		if any == nil {
			any = match
		} else {
			any = &query.BinaryExpr{Left: any, Operator: query.TokenOr, Right: match}
		}
	}
	return any
}

// probeRows reports whether a SELECT 1 FROM table WHERE cond finds a row.
func (db *DB) probeRows(ctx context.Context, from *query.TableRef, cond query.Expression, args []interface{}) (bool, error) {
	probe := &query.SelectStmt{
		Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
		From:    from,
		Where:   cond,
		Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
	}
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	return rows.Next(), nil
}

// earlierRowFails reports whether one of the rows an INSERT through a
// view writes before the row its check option refuses fails on its own:
// a value its column refuses, or a unique key the table or an earlier
// row of the statement holds. The INSERT then reports that error, as
// MySQL, which checks each row just before writing it, does.
func (db *DB) earlierRowFails(ctx context.Context, def *catalog.TableDef, prior []map[string]query.Expression, from *query.TableRef, q string, args []interface{}) (bool, error) {
	if len(prior) == 0 {
		return false, nil
	}
	keys := db.tableUniqueKeys(def)
	seen := map[string]bool{}
	for _, known := range prior {
		if refusedValue(def, known) {
			return true, nil
		}
		for ki, key := range keys {
			var b strings.Builder
			fmt.Fprintf(&b, "%d", ki)
			complete := true
			for _, col := range key {
				v, ok := literalValue(known[strings.ToLower(col)])
				if !ok || v == nil {
					complete = false
					break
				}
				fmt.Fprintf(&b, "\x00%T:%v", v, v)
			}
			if !complete {
				continue
			}
			if seen[b.String()] {
				return true, nil
			}
			seen[b.String()] = true
		}
		if match := rowKeyMatch(keys, known, q); match != nil {
			dup, err := db.probeRows(ctx, from, match, args)
			if err != nil || dup {
				return dup, err
			}
		}
	}
	return false, nil
}

// refusedValue reports whether a literal among values (by lower-case
// column name) fails its column's type check in this statement.
func refusedValue(def *catalog.TableDef, values map[string]query.Expression) bool {
	for i := range def.Columns {
		col := &def.Columns[i]
		e, ok := values[strings.ToLower(col.Name)]
		if !ok {
			continue
		}
		var v interface{}
		switch lit := e.(type) {
		case *query.StringLiteral:
			if lit.Hex {
				continue
			}
			v = lit.Value
		case *query.NumberLiteral:
			v = lit.Value
		default:
			continue
		}
		if catalog.StrictWriteRefuses(col, v) {
			return true
		}
	}
	return false
}

// conditionHolds evaluates a condition without a table.
func (db *DB) conditionHolds(ctx context.Context, cond query.Expression, args []interface{}) (bool, error) {
	probe := &query.SelectStmt{Columns: []query.Expression{&query.FunctionCall{Name: "IFNULL",
		Args: []query.Expression{cond, &query.NumberLiteral{Value: 0, Raw: "0"}}}}}
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, nil
	}
	var v interface{}
	if err := rows.Scan(&v); err != nil {
		return false, err
	}
	switch x := v.(type) {
	case bool:
		return x, nil
	case int64:
		return x != 0, nil
	case float64:
		return x != 0, nil
	}
	return v != nil && fmt.Sprint(v) != "0", nil
}

// columnDefaultExpr parses a column's DEFAULT text (NULL when it has none).
func columnDefaultExpr(text string) query.Expression {
	if strings.TrimSpace(text) == "" {
		return &query.NullLiteral{}
	}
	if stmt, err := query.Parse("SELECT " + text); err == nil {
		if sel, ok := stmt.(*query.SelectStmt); ok && len(sel.Columns) == 1 {
			return sel.Columns[0]
		}
	}
	return &query.NullLiteral{}
}

// substituteColumns returns a copy of e with each column reference
// (unqualified, or qualified by alias) named in values replaced.
func substituteColumns(e query.Expression, values map[string]query.Expression, alias, table string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		qualifier, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" {
			return false
		}
		if qualifier != "" && !strings.EqualFold(qualifier, alias) && !strings.EqualFold(qualifier, table) {
			return true
		}
		if repl, ok := values[strings.ToLower(column)]; ok && v.CanSet() {
			r := query.CloneExpression(repl)
			v.Set(reflect.ValueOf(&r).Elem())
		}
		return true
	})
	return holder.E
}

// joinViewUpdate rewrites an UPDATE of a view over a join of base tables
// into the multi-table UPDATE of those tables, as MySQL writes through such
// a view: every SET column must be a plain column of one base table (1393
// for two tables, 1348 for a computed one), and the view's WHERE is ANDed
// in. ok is false when s does not name such a view. Views over other
// views, derived tables, USING/NATURAL joins or grouping keep the
// not-updatable error, as do outer joins and WITH CHECK OPTION views here.
func (db *DB) joinViewUpdate(s *query.UpdateStmt) (query.Statement, bool, error) {
	if _, found := db.catalog.ColumnExists(s.Table, ""); found {
		return nil, false, nil // a table
	}
	view, err := db.catalog.GetView(s.Table)
	if err != nil || view == nil || len(view.Joins) == 0 {
		return nil, false, nil //nolint:nilerr // no join view: the other paths answer
	}
	notUpdatable := viewNotUpdatable(s.Table, "UPDATE")
	if len(s.OrderBy) > 0 {
		return nil, true, fmt.Errorf("Incorrect usage of UPDATE and ORDER BY") //nolint:staticcheck // MySQL's message (1221)
	}
	if s.Limit != nil {
		return nil, true, fmt.Errorf("Incorrect usage of UPDATE and LIMIT") //nolint:staticcheck // MySQL's message (1221)
	}
	if db.catalog.ViewIsTemptable(s.Table) || db.catalog.ViewHasCheckOption(s.Table) ||
		len(view.GroupBy) > 0 || view.Having != nil || view.Distinct || view.Limit != nil || view.Offset != nil ||
		len(s.Returning) > 0 || view.From == nil {
		return nil, true, notUpdatable
	}
	if every, _ := query.ViewWriteBlockers(view); every {
		return nil, true, notUpdatable
	}
	m, err := db.mapJoinViewColumns(view, notUpdatable)
	if err != nil {
		return nil, true, err
	}
	refs, exprs, owners, bases := m.refs, m.exprs, m.owners, m.bases
	target := ""
	sets := make([]*query.SetClause, 0, len(s.Set))
	for _, set := range s.Set {
		lc := strings.ToLower(set.Column)
		if _, ok := exprs[lc]; !ok {
			return nil, true, fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
		q, plain := owners[lc]
		if !plain {
			return nil, true, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
		}
		if target == "" {
			target = q
		} else if !strings.EqualFold(target, q) {
			return nil, true, fmt.Errorf("Can not modify more than one base table through a join view '%s'", s.Table) //nolint:staticcheck // MySQL's message (1393)
		}
		sets = append(sets, &query.SetClause{Table: q, Column: bases[lc], Value: substituteColumns(set.Value, exprs, s.Alias, s.Table)})
	}
	if reads := query.SubqueryTablesIn(view.Where); len(reads) > 0 {
		// A WHERE subquery reading the changed table refuses the UPDATE
		// (MySQL's 1288; the view stays IS_UPDATABLE).
		for _, ref := range refs {
			q := ref.Alias
			if q == "" {
				q = ref.Name
			}
			if strings.EqualFold(q, target) && reads[strings.ToLower(ref.Name)] {
				return nil, true, notUpdatable
			}
		}
	}
	joins := make([]*query.JoinClause, len(view.Joins))
	for i, j := range view.Joins {
		cp := *j
		cp.Condition = query.CloneExpression(j.Condition)
		joins[i] = &cp
	}
	return &query.UpdateStmt{
		Ignore: s.Ignore,
		Table:  view.From.Name,
		Alias:  view.From.Alias,
		Set:    sets,
		Joins:  joins,
		Where:  andExprs(query.CloneExpression(view.Where), substituteColumns(s.Where, exprs, s.Alias, s.Table)),
	}, true, nil
}

// joinViewColumns maps the columns of a view over inner joins of base
// tables: refs are the joined tables, exprs each view column (lower case)
// as an expression over them, owners and bases a plain column's table
// qualifier and base column; computed is set when some view column is an
// expression.
type joinViewColumns struct {
	refs     []*query.TableRef
	exprs    map[string]query.Expression
	owners   map[string]string
	bases    map[string]string
	computed bool
}

// mapJoinViewColumns maps view's columns onto its joined base tables, or
// fails with notUpdatable for outer, USING or NATURAL joins, joins of
// views or derived tables and columns it cannot place.
func (db *DB) mapJoinViewColumns(view *query.SelectStmt, notUpdatable error) (*joinViewColumns, error) {
	m := &joinViewColumns{}
	type joined struct {
		qualifier string
		columns   []string
	}
	refs := []*query.TableRef{view.From}
	for _, j := range view.Joins {
		if j == nil || j.Natural || len(j.Using) > 0 {
			return nil, notUpdatable
		}
		switch j.Type {
		case query.TokenLeft, query.TokenRight, query.TokenOuter, query.TokenFull:
			return nil, notUpdatable // MySQL writes through inner joins only
		}
		refs = append(refs, j.Table)
	}
	var tables []joined
	for _, ref := range refs {
		if ref == nil || ref.Name == "" || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil ||
			ref.JSONTable != nil || ref.Lateral {
			return nil, notUpdatable
		}
		def, err := db.catalog.GetTable(ref.Name)
		if err != nil {
			return nil, notUpdatable // a view in the join
		}
		q := ref.Alias
		if q == "" {
			q = ref.Name
		}
		jt := joined{qualifier: q}
		for _, c := range def.Columns {
			if !c.Hidden && !c.Invisible {
				jt.columns = append(jt.columns, c.Name)
			}
		}
		tables = append(tables, jt)
	}
	ownerOf := func(col string) (string, string, bool) {
		owner, name := "", ""
		for _, t := range tables {
			for _, c := range t.columns {
				if strings.EqualFold(c, col) {
					if owner != "" {
						return "", "", false // ambiguous
					}
					owner, name = t.qualifier, c
				}
			}
		}
		return owner, name, owner != ""
	}
	exprs := map[string]query.Expression{} // view column -> expression over the tables
	owners := map[string]string{}          // view column -> its table, for plain columns
	bases := map[string]string{}           // view column -> its base column
	add := func(name, q, base string) {
		lc := strings.ToLower(name)
		exprs[lc] = &query.QualifiedIdentifier{Table: q, Column: base}
		owners[lc], bases[lc] = q, base
	}
	for _, item := range view.Columns {
		expr, alias := item, ""
		if a, ok := item.(*query.AliasExpr); ok {
			expr, alias = a.Expr, a.Alias
		}
		if hasAggregateCall(expr) {
			return nil, notUpdatable
		}
		switch x := expr.(type) {
		case *query.StarExpr:
			for _, t := range tables {
				if x.Table == "" || strings.EqualFold(x.Table, t.qualifier) {
					for _, c := range t.columns {
						add(c, t.qualifier, c)
					}
				}
			}
			continue
		case *query.QualifiedIdentifier:
			if x.Column == "*" {
				return nil, notUpdatable
			}
			q, base := x.Table, x.Column
			for _, t := range tables {
				if strings.EqualFold(t.qualifier, q) {
					q = t.qualifier
				}
			}
			name := alias
			if name == "" {
				name = base
			}
			add(name, q, base)
			continue
		case *query.Identifier:
			if !strings.Contains(x.Name, ".") {
				q, base, ok := ownerOf(x.Name)
				if !ok {
					return nil, notUpdatable
				}
				name := alias
				if name == "" {
					name = base
				}
				add(name, q, base)
				continue
			}
		}
		m.computed = true
		if alias != "" {
			exprs[strings.ToLower(alias)] = expr // computed: not updatable
		}
	}
	m.refs, m.exprs, m.owners, m.bases = refs, exprs, owners, bases
	return m, nil
}

// joinViewInsert rewrites an INSERT into a view over inner joins of base
// tables into an INSERT into one of them, as MySQL inserts through such a
// view: the statement names its columns (1394 otherwise), all of one base
// table (1393), and the view computes none of its columns (1471). REPLACE
// is refused as a delete through the join view (1395). ok is false when
// s does not name a join view.
func (db *DB) joinViewInsert(s *query.InsertStmt) (query.Statement, bool, error) {
	if _, found := db.catalog.ColumnExists(s.Table, ""); found {
		return nil, false, nil // a table
	}
	view, err := db.catalog.GetView(s.Table)
	if err != nil || view == nil || len(view.Joins) == 0 {
		return nil, false, nil //nolint:nilerr // no join view: the other paths answer
	}
	if s.ConflictAction == query.ConflictReplace {
		return nil, true, fmt.Errorf("Can not delete from join view '%s'", s.Table) //nolint:staticcheck // MySQL's message (1395)
	}
	notInsertable := viewNotUpdatable(s.Table, "INSERT")
	if db.catalog.ViewIsTemptable(s.Table) || db.catalog.ViewHasCheckOption(s.Table) ||
		len(view.GroupBy) > 0 || view.Having != nil || view.Distinct || view.Limit != nil || view.Offset != nil ||
		len(s.Returning) > 0 || len(s.Partitions) > 0 || view.From == nil {
		return nil, true, notInsertable
	}
	if every, insertDelete := query.ViewWriteBlockers(view); every || insertDelete {
		return nil, true, notInsertable
	}
	m, err := db.mapJoinViewColumns(view, notInsertable)
	if err != nil {
		return nil, true, err
	}
	if m.computed {
		return nil, true, notInsertable
	}
	if len(s.Columns) == 0 {
		return nil, true, fmt.Errorf("Can not insert into join view '%s' without fields list", s.Table) //nolint:staticcheck // MySQL's message (1394)
	}
	target := ""
	place := func(col string) (string, error) {
		lc := strings.ToLower(col)
		if _, ok := m.exprs[lc]; !ok {
			return "", fmt.Errorf("Unknown column '%s' in 'field list'", col) //nolint:staticcheck // MySQL's message (1054)
		}
		q := m.owners[lc]
		if target == "" {
			target = q
		} else if !strings.EqualFold(target, q) {
			return "", fmt.Errorf("Can not modify more than one base table through a join view '%s'", s.Table) //nolint:staticcheck // MySQL's message (1393)
		}
		return m.bases[lc], nil
	}
	cp := *s
	cp.Columns = make([]string, len(s.Columns))
	for i, col := range s.Columns {
		if cp.Columns[i], err = place(col); err != nil {
			return nil, true, err
		}
	}
	// The target table's view columns read its base columns in ON
	// DUPLICATE KEY UPDATE; the other tables' stay qualified (unknown
	// there, as in MySQL).
	own := map[string]query.Expression{}
	for lc, q := range m.owners {
		if strings.EqualFold(q, target) {
			own[lc] = &query.Identifier{Name: m.bases[lc]}
		} else {
			own[lc] = m.exprs[lc]
		}
	}
	if s.OnConflict != nil {
		oc := *s.OnConflict
		oc.DoUpdate = make([]*query.SetClause, len(s.OnConflict.DoUpdate))
		for i, set := range s.OnConflict.DoUpdate {
			base, err := place(set.Column)
			if err != nil {
				return nil, true, err
			}
			c := *set
			c.Table, c.Column = "", base
			c.Value = substituteColumns(set.Value, own, "", s.Table)
			oc.DoUpdate[i] = &c
		}
		oc.Columns = make([]string, len(s.OnConflict.Columns))
		for i, col := range s.OnConflict.Columns {
			if oc.Columns[i], err = place(col); err != nil {
				return nil, true, err
			}
		}
		oc.Where = substituteColumns(s.OnConflict.Where, own, "", s.Table)
		cp.OnConflict = &oc
	}
	for _, ref := range m.refs {
		q := ref.Alias
		if q == "" {
			q = ref.Name
		}
		if strings.EqualFold(q, target) {
			cp.Table = ref.Name
			return &cp, true, nil
		}
	}
	return nil, true, notInsertable
}
