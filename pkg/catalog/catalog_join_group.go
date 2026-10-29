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
	aliases := map[string]string{} // lowercased table alias -> derived table name
	for _, j := range out.Joins {
		if j.Table == nil || j.Table.JoinGroup == nil {
			continue
		}
		derived, groupAliases, err := c.joinGroupDerived(j.Table.JoinGroup)
		if err != nil {
			return nil, err
		}
		for a := range groupAliases {
			aliases[a] = j.Table.Name
		}
		groups = append(groups, pending{j.Table, derived})
		j.Table.JoinGroup = nil // not walked by the rewrite below
	}
	// Top-level unaliased references keep their column name.
	for i, col := range out.Columns {
		if q, ok := col.(*query.QualifiedIdentifier); ok {
			if _, grouped := aliases[strings.ToLower(q.Table)]; grouped {
				out.Columns[i] = &query.AliasExpr{Expr: q, Alias: q.Column}
			}
		}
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
	if ref.Subquery != nil || ref.SubqueryStmt != nil {
		return nil, fmt.Errorf("a derived table inside a parenthesized join is not supported")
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
