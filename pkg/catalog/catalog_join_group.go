package catalog

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Parenthesized join groups: x LEFT JOIN (a INNER JOIN b ON c1) ON c2.
// ORMs write them for nested includes (Sequelize's belongsToMany), and the
// group must be joined as a whole: flattening it into the join chain turns
// the LEFT JOIN of the group into a LEFT JOIN of a followed by an INNER
// JOIN of b, which drops the x rows whose a has no b. expandJoinGroups runs
// each group as a derived table whose columns are named alias\x1fcolumn,
// and rewrites the statement's alias.column references to them, so the
// group's tables stay addressable by their own aliases.

const joinGroupSep = "\x1f"

func hasJoinGroups(stmt *query.SelectStmt) bool {
	if stmt.From != nil && stmt.From.JoinGroup != nil {
		return true
	}
	for _, j := range stmt.Joins {
		if j.Table != nil && j.Table.JoinGroup != nil {
			return true
		}
	}
	return false
}

// expandJoinGroups returns stmt with its join groups replaced by derived
// tables (stmt itself when it has none). Callers hold c.mu.
func (c *Catalog) expandJoinGroups(stmt *query.SelectStmt) (*query.SelectStmt, error) {
	if !hasJoinGroups(stmt) {
		return stmt, nil
	}
	out, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("cannot expand join groups")
	}
	// A group first in FROM joins like the rest of the chain.
	if g := out.From; g != nil && g.JoinGroup != nil {
		out.From = g.JoinGroup.From
		out.Joins = append(append([]*query.JoinClause{}, g.JoinGroup.Joins...), out.Joins...)
	}
	type pending struct {
		ref     *query.TableRef
		derived *query.SelectStmt
	}
	var groups []pending
	groupVis := map[*query.TableRef][]visCol{}
	aliases := map[string]string{} // lowercased table alias -> derived table name
	// Unqualified names: the group columns each column name could be, and
	// the names a table outside the groups has.
	groupCols := map[string][]*query.QualifiedIdentifier{}
	outside := map[string]bool{}
	noteOutside := func(ref *query.TableRef) {
		if ref == nil || ref.JoinGroup != nil {
			return
		}
		if ref.Subquery != nil {
			if names, ok := derivedSelectColumnNames(ref.Subquery); ok {
				for _, n := range names {
					outside[strings.ToLower(n)] = true
				}
			}
			return
		}
		if cols, err := c.joinGroupTableColumns(ref); err == nil {
			for _, n := range cols {
				outside[strings.ToLower(n)] = true
			}
		}
	}
	noteOutside(out.From)
	for _, j := range out.Joins {
		noteOutside(j.Table)
	}
	for _, j := range out.Joins {
		if j.Table == nil || j.Table.JoinGroup == nil {
			continue
		}
		vis, err := c.groupVisible(j.Table.JoinGroup, j.Table.Name)
		if err != nil {
			return nil, err
		}
		groupVis[j.Table] = vis
		derived, groupAliases, err := c.joinGroupDerived(j.Table.JoinGroup)
		if err != nil {
			return nil, err
		}
		for a := range groupAliases {
			aliases[a] = j.Table.Name
		}
		for _, col := range derived.Columns {
			key := col.(*query.AliasExpr).Alias
			name := strings.ToLower(key[strings.Index(key, joinGroupSep)+len(joinGroupSep):])
			groupCols[name] = append(groupCols[name], &query.QualifiedIdentifier{Table: j.Table.Name, Column: key})
		}
		groups = append(groups, pending{j.Table, derived})
		j.Table.JoinGroup = nil // not walked by the rewrite below
	}
	if err := c.rewriteGroupNaturalJoins(out, groupVis); err != nil {
		return nil, err
	}
	// An unqualified name of exactly one grouped table's column, which no
	// other table has, reads that column: (t1, t2) JOIN (t3, t4) ON a < y.
	unqualified := map[string]*query.QualifiedIdentifier{}
	for name, refs := range groupCols {
		if len(refs) == 1 && !outside[name] {
			unqualified[name] = refs[0]
		}
	}
	// Top-level unaliased references keep their column name.
	for i, col := range out.Columns {
		if q, ok := col.(*query.QualifiedIdentifier); ok {
			if _, grouped := aliases[strings.ToLower(q.Table)]; grouped {
				out.Columns[i] = &query.AliasExpr{Expr: q, Alias: q.Column}
			}
		}
	}
	if len(unqualified) > 0 {
		for i, col := range out.Columns {
			if id, ok := col.(*query.Identifier); ok {
				if _, grouped := unqualified[strings.ToLower(id.Name)]; grouped {
					out.Columns[i] = &query.AliasExpr{Expr: id, Alias: id.Name}
				}
			}
		}
		rewriteUnqualifiedGroupNames(reflect.ValueOf(out).Elem(), unqualified)
	}
	rewriteGroupReferences(reflect.ValueOf(out), aliases)
	for _, g := range groups {
		g.ref.Subquery = g.derived
		g.ref.Alias = g.ref.Name
	}
	return out, nil
}

// joinGroupDerived builds the derived SELECT of a join group and returns
// the table aliases it covers (lowercased).
func (c *Catalog) joinGroupDerived(group *query.SelectStmt) (*query.SelectStmt, map[string]bool, error) {
	inner, err := c.expandJoinGroups(group)
	if err != nil {
		return nil, nil, err
	}
	covered := map[string]bool{}
	derived := &query.SelectStmt{From: inner.From, Joins: inner.Joins}
	refs := []*query.TableRef{inner.From}
	for _, j := range inner.Joins {
		refs = append(refs, j.Table)
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if ref.Subquery != nil && strings.HasPrefix(ref.Name, "__derived_") && subqueryIsJoinGroup(ref.Subquery) {
			// A nested group: its columns are named alias\x1fcolumn already.
			for _, col := range ref.Subquery.Columns {
				key := col.(*query.AliasExpr).Alias
				covered[strings.ToLower(key[:strings.Index(key, joinGroupSep)])] = true
				derived.Columns = append(derived.Columns, &query.AliasExpr{
					Expr: &query.QualifiedIdentifier{Table: alias, Column: key}, Alias: key})
			}
			continue
		}
		cols, err := c.joinGroupTableColumns(ref)
		if err != nil {
			return nil, nil, err
		}
		covered[strings.ToLower(alias)] = true
		for _, col := range cols {
			derived.Columns = append(derived.Columns, &query.AliasExpr{
				Expr: &query.QualifiedIdentifier{Table: alias, Column: col}, Alias: alias + joinGroupSep + col})
		}
	}
	return derived, covered, nil
}

// subqueryIsJoinGroup reports whether a derived table came from a join group.
func subqueryIsJoinGroup(s *query.SelectStmt) bool {
	for _, col := range s.Columns {
		a, ok := col.(*query.AliasExpr)
		if !ok || !strings.Contains(a.Alias, joinGroupSep) {
			return false
		}
	}
	return len(s.Columns) > 0
}

// joinGroupTableColumns lists the columns of a table or view in a group.
func (c *Catalog) joinGroupTableColumns(ref *query.TableRef) ([]string, error) {
	if ref.SubqueryStmt != nil {
		return nil, fmt.Errorf("a derived set operation inside a parenthesized join is not supported")
	}
	if sub := ref.Subquery; sub != nil {
		// A derived table: its named columns, or SELECT * of one table.
		if names, ok := derivedSelectColumnNames(sub); ok {
			return names, nil
		}
		if len(sub.Columns) == 1 && len(sub.Joins) == 0 && sub.From != nil && sub.From.Subquery == nil &&
			sub.From.SubqueryStmt == nil && sub.From.JoinGroup == nil && sub.From.JSONTable == nil {
			if _, star := sub.Columns[0].(*query.StarExpr); star {
				return c.joinGroupTableColumns(&query.TableRef{Name: sub.From.Name})
			}
		}
		return nil, fmt.Errorf("a derived table inside a parenthesized join must name its columns")
	}
	if t, err := c.getTableLocked(ref.Name); err == nil {
		cols := make([]string, len(t.Columns))
		for i, col := range t.Columns {
			cols[i] = col.Name
		}
		return cols, nil
	}
	if view, err := c.getViewLocked(ref.Name); err == nil {
		if names, ok := derivedSelectColumnNames(view); ok {
			return names, nil
		}
		return nil, fmt.Errorf("view %s in a parenthesized join: cannot list its columns", ref.Name)
	}
	return nil, fmt.Errorf("table '%s' not found", ref.Name)
}

// rewriteGroupReferences rewrites, in place, every alias.column reference
// to a table inside a join group into a reference to the group's derived
// table.
func rewriteGroupReferences(v reflect.Value, aliases map[string]string) {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return
		}
		if q, ok := v.Interface().(*query.QualifiedIdentifier); ok {
			if name, grouped := aliases[strings.ToLower(q.Table)]; grouped {
				q.Column = q.Table + joinGroupSep + q.Column
				q.Table = name
			}
			return
		}
		rewriteGroupReferences(v.Elem(), aliases)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				rewriteGroupReferences(v.Field(i), aliases)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			rewriteGroupReferences(v.Index(i), aliases)
		}
	}
}

// rewriteUnqualifiedGroupNames replaces, in place, the unqualified
// identifiers named in names by their join group column. It does not
// descend into subqueries, whose unqualified names are their own tables'.
func rewriteUnqualifiedGroupNames(v reflect.Value, names map[string]*query.QualifiedIdentifier) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		if id, ok := v.Interface().(*query.Identifier); ok {
			if q, grouped := names[strings.ToLower(id.Name)]; grouped && v.CanSet() {
				v.Set(reflect.ValueOf(&query.QualifiedIdentifier{Table: q.Table, Column: q.Column}))
			}
			return
		}
		rewriteUnqualifiedGroupNames(v.Elem(), names)
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if _, isSelect := v.Interface().(*query.SelectStmt); isSelect {
			return
		}
		rewriteUnqualifiedGroupNames(v.Elem(), names)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				rewriteUnqualifiedGroupNames(v.Field(i), names)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			rewriteUnqualifiedGroupNames(v.Index(i), names)
		}
	}
}

// NATURAL and USING joins next to a join group. The group's derived table
// names its columns alias\x1fcolumn, so the join could not find the common
// columns and became a cross join. Such a join is rewritten to an ON
// condition over MySQL's visible columns (common columns once, coalesced
// to the left side's, or the right side's for RIGHT JOIN; then the left
// side's others, then the right side's), and a bare * of the statement is
// expanded to those columns.

// visCol is a visible column of a join chain: its name and where it is
// read (a table alias and column, or a group and its column key).
type visCol struct {
	name   string
	table  string
	column string
}

func (v visCol) expr() query.Expression {
	return &query.QualifiedIdentifier{Table: v.table, Column: v.column}
}

// groupVisible is a join group's visible columns, read from its derived
// table (named groupName) by their keys.
func (c *Catalog) groupVisible(group *query.SelectStmt, groupName string) ([]visCol, error) {
	inner, err := c.chainVisible(group.From, group.Joins, func(ref *query.TableRef, nested string) ([]visCol, error) {
		if ref.JoinGroup != nil {
			vis, err := c.groupVisible(ref.JoinGroup, nested)
			if err != nil {
				return nil, err
			}
			return vis, nil
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		cols, err := c.joinGroupTableColumns(ref)
		if err != nil {
			return nil, err
		}
		out := make([]visCol, len(cols))
		for i, col := range cols {
			out[i] = visCol{name: col, table: groupName, column: alias + joinGroupSep + col}
		}
		return out, nil
	}, nil)
	if err != nil {
		return nil, err
	}
	// A nested group's keys are the outer group's keys too.
	for i := range inner {
		inner[i].table = groupName
	}
	return inner, nil
}

// chainVisible folds a join chain into its visible columns; refCols lists
// one table's. rewrite, when set, is called for every NATURAL/USING join
// with the left side's and right side's visible columns.
func (c *Catalog) chainVisible(from *query.TableRef, joins []*query.JoinClause,
	refCols func(ref *query.TableRef, name string) ([]visCol, error),
	rewrite func(j *query.JoinClause, left, right []visCol)) ([]visCol, error) {
	if from == nil {
		return nil, nil
	}
	vis, err := refCols(from, from.Name)
	if err != nil {
		return nil, err
	}
	for _, j := range joins {
		if j == nil || j.Table == nil {
			continue
		}
		right, err := refCols(j.Table, j.Table.Name)
		if err != nil {
			return nil, err
		}
		if !j.Natural && len(j.Using) == 0 {
			vis = append(vis, right...)
			continue
		}
		var common []string
		if j.Natural {
			for _, r := range right {
				for _, l := range vis {
					if strings.EqualFold(l.name, r.name) {
						common = append(common, r.name)
						break
					}
				}
			}
		} else {
			common = j.Using
		}
		if rewrite != nil {
			rewrite(j, vis, right)
		}
		isCommon := func(n string) bool {
			for _, c := range common {
				if strings.EqualFold(c, n) {
					return true
				}
			}
			return false
		}
		find := func(list []visCol, n string) (visCol, bool) {
			for _, v := range list {
				if strings.EqualFold(v.name, n) {
					return v, true
				}
			}
			return visCol{}, false
		}
		// RIGHT JOIN lists the right side first (MySQL: a LEFT JOIN with
		// the sides swapped).
		first, second := vis, right
		if j.Type == query.TokenRight {
			first, second = right, vis
		}
		var next []visCol
		for _, n := range common {
			if v, ok := find(first, n); ok {
				next = append(next, v)
			} else if v, ok := find(second, n); ok {
				next = append(next, v)
			}
		}
		for _, side := range [][]visCol{first, second} {
			for _, v := range side {
				if !isCommon(v.name) {
					next = append(next, v)
				}
			}
		}
		vis = next
	}
	return vis, nil
}

// rewriteGroupNaturalJoins turns the NATURAL/USING joins of a chain with
// join groups into ON joins and expands a bare * to the visible columns.
// groupVis holds each group reference's visible columns.
func (c *Catalog) rewriteGroupNaturalJoins(out *query.SelectStmt, groupVis map[*query.TableRef][]visCol) error {
	needed := false
	seenGroup := false
	for _, j := range out.Joins {
		if j == nil || j.Table == nil {
			continue
		}
		if _, isGroup := groupVis[j.Table]; isGroup {
			seenGroup = true
		}
		if seenGroup && (j.Natural || len(j.Using) > 0) {
			needed = true
		}
	}
	if !needed {
		return nil
	}
	refCols := func(ref *query.TableRef, _ string) ([]visCol, error) {
		if vis, ok := groupVis[ref]; ok {
			return vis, nil
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		cols, err := c.joinGroupTableColumns(ref)
		if err != nil {
			return nil, err
		}
		out := make([]visCol, len(cols))
		for i, col := range cols {
			out[i] = visCol{name: col, table: alias, column: col}
		}
		return out, nil
	}
	var rewriteErr error
	vis, err := c.chainVisible(out.From, out.Joins, refCols, func(j *query.JoinClause, left, right []visCol) {
		names := j.Using
		if j.Natural {
			names = nil
			for _, r := range right {
				for _, l := range left {
					if strings.EqualFold(l.name, r.name) {
						names = append(names, r.name)
						break
					}
				}
			}
		}
		var cond query.Expression
		for _, n := range names {
			var l, r *visCol
			ambiguous := false
			for _, side := range []struct {
				list []visCol
				hit  **visCol
			}{{left, &l}, {right, &r}} {
				for i := range side.list {
					if strings.EqualFold(side.list[i].name, n) {
						if *side.hit != nil {
							ambiguous = true
						}
						*side.hit = &side.list[i]
					}
				}
			}
			if ambiguous {
				rewriteErr = fmt.Errorf("Column '%s' in from clause is ambiguous", n) //nolint:staticcheck // MySQL's message (1052)
				return
			}
			if l == nil || r == nil {
				rewriteErr = fmt.Errorf("Unknown column '%s' in 'from clause'", n) //nolint:staticcheck // MySQL's message (1054)
				return
			}
			eq := &query.BinaryExpr{Left: l.expr(), Operator: query.TokenEq, Right: r.expr()}
			if cond == nil {
				cond = eq
			} else {
				cond = &query.BinaryExpr{Left: cond, Operator: query.TokenAnd, Right: eq}
			}
		}
		if cond == nil {
			cond = &query.BooleanLiteral{Value: true}
		}
		if j.Type == query.TokenCross || j.Type == 0 {
			j.Type = query.TokenInner
		}
		j.Natural, j.Using, j.Condition = false, nil, cond
	})
	if err != nil {
		return err
	}
	if rewriteErr != nil {
		return rewriteErr
	}
	var cols []query.Expression
	for _, col := range out.Columns {
		if s, ok := col.(*query.StarExpr); ok && s.Table == "" {
			for _, v := range vis {
				cols = append(cols, &query.AliasExpr{Expr: v.expr(), Alias: v.name})
			}
			continue
		}
		cols = append(cols, col)
	}
	out.Columns = cols
	return nil
}
