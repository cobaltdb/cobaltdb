package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkGroupOnAggregate refuses a GROUP BY item naming a select item that
// is an aggregate or window function, by position or by alias, as MySQL
// does (1056 "Can't group on 'c'"):
//
//	SELECT COUNT(*) AS c FROM t GROUP BY c
//	SELECT a, COUNT(*) FROM t GROUP BY 2
//	SELECT MAX(a) m FROM t GROUP BY m + 1   ('???')
//
// A name that is a column of the FROM sources is that column (MySQL
// groups by it), so the check needs every source's columns; it is off
// when one cannot be listed. These statements failed with unrelated
// errors or ran.
func (c *Catalog) checkGroupOnAggregate(stmt *query.SelectStmt) error {
	if stmt == nil || len(stmt.GroupBy) == 0 {
		return nil
	}
	itemName := func(i int) string {
		if ae, ok := stmt.Columns[i].(*query.AliasExpr); ok && ae.Alias != "" {
			return ae.Alias
		}
		if i < len(stmt.ColumnText) && stmt.ColumnText[i] != "" {
			return stmt.ColumnText[i]
		}
		return exprToSQL(stmt.Columns[i])
	}
	var columns func(string) bool
	columnsKnown := true
	isColumn := func(name string) bool {
		if columns == nil && columnsKnown {
			columns, columnsKnown = c.allSourceColumnNames(stmt)
		}
		return !columnsKnown || columns(name)
	}
	aliasItem := func(name string) int {
		for i, col := range stmt.Columns {
			if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, name) {
				return i
			}
		}
		return -1
	}
	for _, g := range stmt.GroupBy {
		if nl, ok := g.(*query.NumberLiteral); ok {
			if p, ok := query.OrdinalPosition(nl); ok && p >= 1 && p <= len(stmt.Columns) && !starBefore(stmt.Columns, p-1) {
				if groupsOnAggregate(unaliased(stmt.Columns[p-1])) {
					return cantGroupOn(itemName(p - 1))
				}
			}
			continue
		}
		bad := false
		top := false
		query.EachBlockNode(g, func(n query.Expression) bool {
			id, ok := n.(*query.Identifier)
			if !ok || id.Name == "" || strings.Contains(id.Name, ".") {
				return true
			}
			if i := aliasItem(id.Name); i >= 0 && groupsOnAggregate(unaliased(stmt.Columns[i])) && !isColumn(id.Name) {
				bad, top = true, n == g
				return false
			}
			return true
		})
		if bad {
			if top {
				return cantGroupOn(g.(*query.Identifier).Name)
			}
			return cantGroupOn("???")
		}
	}
	return nil
}

func cantGroupOn(name string) error {
	return fmt.Errorf("Can't group on '%s'", name) //nolint:staticcheck // MySQL's message (1056)
}

// groupsOnAggregate reports whether e holds an aggregate or a window
// function outside subqueries.
func groupsOnAggregate(e query.Expression) bool {
	found := false
	query.EachBlockNode(e, func(n query.Expression) bool {
		switch x := n.(type) {
		case *query.WindowExpr:
			found = true
		case *query.FunctionCall:
			found = isAggregateCall(x)
		}
		return !found
	})
	return found
}

// allSourceColumnNames reports the column names of every FROM source,
// and false when one source's columns cannot be listed.
func (c *Catalog) allSourceColumnNames(stmt *query.SelectStmt) (func(string) bool, bool) {
	if stmt.From == nil {
		return func(string) bool { return false }, true
	}
	names := map[string]bool{}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil && j.Table != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		cols, ok := c.staticSourceColumns(ref)
		if !ok {
			return nil, false
		}
		for _, n := range cols {
			names[strings.ToLower(n)] = true
		}
	}
	return func(name string) bool { return names[strings.ToLower(name)] }, true
}
