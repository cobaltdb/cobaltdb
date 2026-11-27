package engine

import (
	"context"
	"fmt"
	"reflect"
	"strings"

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
		checked := db.catalog.ViewHasCheckOption(name)
		if target == nil {
			target = step
			target.view = name
			if checked {
				target.check = &query.BooleanLiteral{Value: true}
			}
		} else {
			if checked && target.check == nil {
				target.check = &query.BooleanLiteral{Value: true}
			}
			// The outer view's columns read this view's columns; a star
			// of the outer view stands for the inner view's columns.
			innerName := target.table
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
			if target.check != nil {
				// CASCADED, as MySQL's default: every view's WHERE counts.
				target.check = target.where
			}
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
		if err != nil || t.check == nil {
			return out, err
		}
		return db.checkViewInsert(ctx, out.(*query.InsertStmt), t, args)
	case *query.UpdateStmt:
		if s.From != nil {
			return stmt, nil
		}
		if len(s.Joins) > 0 {
			return db.rewriteMultiTableViewUpdate(s)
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
			if !ok || base == "" {
				return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
			}
			c := *set
			c.Column = base
			c.Value = rewriteViewColumns(set.Value, t, []string{s.Table})
			oc.DoUpdate[i] = &c
		}
		cp.OnConflict = &oc
	}
	return &cp, nil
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
	var kept [][]query.Expression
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
		ok, err := db.conditionHolds(ctx, substituteColumns(t.check, known, t.alias, t.table), args)
		if err != nil {
			return nil, err
		}
		if !ok {
			if !ignore {
				return nil, errCheckOption(t.view)
			}
			continue // INSERT IGNORE skips the row, as MySQL does
		}
		kept = append(kept, row)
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
	after := t.check
	for i := len(s.Set) - 1; i >= 0; i-- {
		set := s.Set[i]
		after = substituteColumns(after, map[string]query.Expression{strings.ToLower(set.Column): set.Value}, t.alias, t.table)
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
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return errCheckOption(t.view)
	}
	return nil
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
