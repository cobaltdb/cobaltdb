package catalog

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A derived table may share its alias with a base table or view of the
// same FROM clause (MySQL accepts `FROM t1 t, (SELECT 2 b) t`; two derived
// tables of one alias are 1066). Each name then resolves to the table of
// that alias that has it: t.b is the derived table's column, t.a the base
// table's, a name both have is 1052, and t.* is both tables' columns.
// expandSharedAliases gives such a derived table an alias of its own and
// rewrites the statement's references to it.

// sharedAliasSep joins a shared alias and the suffix naming its derived
// table.
const sharedAliasSep = "\x1fderived"

// sharedAliasRefs returns the derived tables of stmt's FROM clause whose
// alias a base table or view of the clause also has.
func sharedAliasRefs(stmt *query.SelectStmt) []*query.TableRef {
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	base := map[string]bool{}
	for _, ref := range refs {
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			continue
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		base[name] = true
	}
	var out []*query.TableRef
	for _, ref := range refs {
		if ref != nil && ref.Subquery != nil && ref.JoinGroup == nil && ref.Alias != "" && base[ref.Alias] {
			out = append(out, ref)
		}
	}
	return out
}

// expandSharedAliases returns stmt with its derived tables that share an
// alias with a base table renamed (stmt itself when there are none).
// Callers hold c.mu.
func (c *Catalog) expandSharedAliases(stmt *query.SelectStmt) (*query.SelectStmt, error) {
	return ExpandSharedAliases(stmt, func(ref *query.TableRef) ([]string, bool) {
		cols, err := c.joinGroupTableColumns(ref)
		return cols, err == nil
	})
}

// ExpandSharedAliases is expandSharedAliases with the columns of a base
// table or view given by columns (the engine types results with it, so
// a result column of the derived table keeps the derived table's type).
func ExpandSharedAliases(stmt *query.SelectStmt, columns func(ref *query.TableRef) ([]string, bool)) (*query.SelectStmt, error) {
	if stmt == nil || len(stmt.Joins) == 0 || len(sharedAliasRefs(stmt)) == 0 {
		return stmt, nil
	}
	out, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok {
		return stmt, nil
	}
	refs := []*query.TableRef{out.From}
	for _, j := range out.Joins {
		refs = append(refs, j.Table)
	}
	byAlias := map[string]*sharedAlias{}
	for _, ref := range sharedAliasRefs(out) {
		names, ok := derivedSelectColumnNames(ref.Subquery)
		if !ok {
			return stmt, nil
		}
		s := &sharedAlias{alias: ref.Alias, renamed: ref.Alias + sharedAliasSep, base: map[string]bool{}, derived: map[string]bool{}}
		for _, n := range names {
			s.derived[strings.ToLower(n)] = true
		}
		for _, other := range refs {
			if other == nil || other.Subquery != nil || other.SubqueryStmt != nil || other.JoinGroup != nil || other.JSONTable != nil {
				continue
			}
			if name := other.Alias; name == ref.Alias || name == "" && other.Name == ref.Alias {
				cols, ok := columns(other)
				if !ok {
					return stmt, nil // the statement's own path reports the table
				}
				for _, n := range cols {
					s.base[strings.ToLower(n)] = true
				}
			}
		}
		if ref.Name == ref.Alias {
			ref.Name = s.renamed // a derived table first in FROM is looked up by name
		}
		ref.Alias = s.renamed
		byAlias[s.alias] = s
	}
	// t.* is the columns of every table named t, in FROM order.
	var cols []query.Expression
	for _, col := range out.Columns {
		star, ok := col.(*query.StarExpr)
		if s := byAlias[starTable(star, ok)]; s != nil {
			for _, ref := range refs {
				switch {
				case ref == nil:
				case ref.Alias == s.renamed:
					cols = append(cols, &query.StarExpr{Table: s.renamed})
				case ref.Subquery == nil && (ref.Alias == s.alias || ref.Alias == "" && ref.Name == s.alias):
					cols = append(cols, star)
				}
			}
			continue
		}
		cols = append(cols, col)
	}
	out.Columns = cols
	var rewriteErr error
	clause := "field list"
	rewrite := func(v reflect.Value) {
		rewriteSharedAliasRefs(v, byAlias, clause, &rewriteErr)
	}
	for i := range out.Columns {
		rewrite(reflect.ValueOf(&out.Columns[i]).Elem())
	}
	clause = "on clause"
	for _, j := range out.Joins {
		rewrite(reflect.ValueOf(&j.Condition).Elem())
	}
	clause = "where clause"
	rewrite(reflect.ValueOf(&out.Where).Elem())
	clause = "group statement"
	rewrite(reflect.ValueOf(&out.GroupBy).Elem())
	clause = "having clause"
	rewrite(reflect.ValueOf(&out.Having).Elem())
	clause = "order clause"
	rewrite(reflect.ValueOf(&out.OrderBy).Elem())
	if rewriteErr != nil {
		return nil, rewriteErr
	}
	return out, nil
}

func starTable(star *query.StarExpr, ok bool) string {
	if !ok || star == nil {
		return ""
	}
	return star.Table
}

// sharedAlias is a derived table's alias that a base table also has.
type sharedAlias struct {
	alias, renamed string
	base, derived  map[string]bool // lowercased column names
}

// rewriteSharedAliasRefs points the references t.x whose x only a shared
// alias's derived table has at that table, in place; a name both tables
// have sets *errp (1052). It does not enter subqueries declaring t.
func rewriteSharedAliasRefs(v reflect.Value, byAlias map[string]*sharedAlias, clause string, errp *error) {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return
		}
		switch x := v.Interface().(type) {
		case *query.QualifiedIdentifier:
			s := byAlias[x.Table]
			if s == nil {
				return
			}
			col := strings.ToLower(x.Column)
			switch {
			case s.derived[col] && s.base[col]:
				if *errp == nil {
					*errp = fmt.Errorf("Column '%s.%s' in %s is ambiguous", x.Table, x.Column, clause) //nolint:staticcheck // MySQL's message (1052)
				}
			case s.derived[col]:
				x.Table = s.renamed
			}
			return
		case *query.SelectStmt:
			for _, ref := range sharedAliasScope(x) {
				if byAlias[ref] != nil {
					return // the subquery's own table of that name
				}
			}
		}
		rewriteSharedAliasRefs(v.Elem(), byAlias, clause, errp)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				rewriteSharedAliasRefs(v.Field(i), byAlias, clause, errp)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			rewriteSharedAliasRefs(v.Index(i), byAlias, clause, errp)
		}
	}
}

// sharedAliasScope lists the names s's FROM clause declares.
func sharedAliasScope(s *query.SelectStmt) []string {
	var out []string
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.Alias != "" {
			out = append(out, ref.Alias)
		} else if ref.Name != "" {
			out = append(out, ref.Name)
		}
	}
	add(s.From)
	for _, j := range s.Joins {
		if j != nil {
			add(j.Table)
		}
	}
	return out
}
