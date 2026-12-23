package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkOrderGroupNames refuses a bare ORDER BY or GROUP BY name that
// names two different select items, as MySQL's find_item_in_list does
// (1052 "Column 'v' in order clause is ambiguous", "... in group
// statement ..."):
//
//	SELECT id AS v, v FROM t ORDER BY v
//	SELECT t.v, u.v FROM t JOIN u USING (id) ORDER BY v
//	SELECT * FROM t JOIN u USING (id) ORDER BY v
//
// Select items that are column references are found by their name (the
// alias, else the column's name); two such items of different columns
// are ambiguous. An item that is no column reference and has the name as
// its alias ends the search (the name is that item). When no item has
// the name as its own, columns referenced under another alias are
// found by their column name, and two different ones are ambiguous too.
// Names the select list does not hold are left to the resolvers (they
// name a source's column). A star whose source's columns cannot be
// listed from definitions turns the check off.
func (c *Catalog) checkOrderGroupNames(stmt *query.SelectStmt) error {
	if stmt == nil || (len(stmt.OrderBy) == 0 && len(stmt.GroupBy) == 0) {
		return nil
	}
	var names []string
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if n, ok := bareOrderName(ob.Expr); ok {
				names = append(names, n)
			}
		}
	}
	nOrder := len(names)
	for _, gb := range stmt.GroupBy {
		if n, ok := bareOrderName(gb); ok {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return nil
	}
	items, ok := c.selectNameItems(stmt)
	if !ok {
		return nil
	}
	for i, name := range names {
		if ambiguousSelectName(items, name) {
			clause := "order clause"
			if i >= nOrder {
				clause = "group statement"
			}
			return fmt.Errorf("ambiguous column name: %s in %s", name, clause)
		}
	}
	return nil
}

// bareOrderName is the name of an ORDER BY or GROUP BY item that is an
// unqualified column name.
func bareOrderName(e query.Expression) (string, bool) {
	id, ok := e.(*query.Identifier)
	if !ok || id.Name == "" || strings.Contains(id.Name, ".") {
		return "", false
	}
	return id.Name, true
}

// selectNameItem is a select list item as find_item_in_list sees it:
// its name (alias, or a column reference's column name), and for a
// column reference the column it reads (key) and the column's name.
type selectNameItem struct {
	name   string
	field  bool
	key    string
	column string
}

// selectNameItems lists stmt's select items, stars expanded from the
// sources' definitions; ok is false when a star's columns are unknown.
func (c *Catalog) selectNameItems(stmt *query.SelectStmt) ([]selectNameItem, bool) {
	type source struct {
		name string
		cols []string
	}
	var sources []source
	merged := map[string]bool{}
	sourcesOK := true
	addSource := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		cols, ok := c.staticSourceColumns(ref)
		if !ok {
			sourcesOK = false
			return
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		sources = append(sources, source{strings.ToLower(name), cols})
	}
	addSource(stmt.From)
	for _, j := range stmt.Joins {
		if j == nil {
			continue
		}
		var prior map[string]bool
		if j.Natural {
			prior = map[string]bool{}
			for _, s := range sources {
				for _, col := range s.cols {
					prior[strings.ToLower(col)] = true
				}
			}
		}
		addSource(j.Table)
		for _, u := range j.Using {
			merged[strings.ToLower(u)] = true
		}
		if j.Natural && sourcesOK && len(sources) > 0 {
			for _, col := range sources[len(sources)-1].cols {
				if prior[strings.ToLower(col)] {
					merged[strings.ToLower(col)] = true
				}
			}
		}
	}
	// keyOf is the column an unqualified name reads: a merged USING or
	// NATURAL column, else the first source that has it.
	keyOf := func(table, col string) string {
		lc := strings.ToLower(col)
		if table != "" {
			return strings.ToLower(table) + "." + lc
		}
		if merged[lc] {
			return "." + lc
		}
		for _, s := range sources {
			for _, sc := range s.cols {
				if strings.EqualFold(sc, col) {
					return s.name + "." + lc
				}
			}
		}
		return "?." + lc
	}
	var items []selectNameItem
	field := func(name, table, col string) {
		items = append(items, selectNameItem{name: name, field: true, key: keyOf(table, col), column: col})
	}
	for _, col := range stmt.Columns {
		alias := ""
		if ae, ok := col.(*query.AliasExpr); ok {
			alias, col = ae.Alias, ae.Expr
		}
		switch x := col.(type) {
		case *query.StarExpr:
			if !sourcesOK {
				return nil, false
			}
			seen := map[string]bool{}
			for _, s := range sources {
				if x.Table != "" && !strings.EqualFold(x.Table, s.name) {
					continue
				}
				for _, sc := range s.cols {
					lc := strings.ToLower(sc)
					if x.Table == "" && merged[lc] {
						if seen[lc] {
							continue
						}
						seen[lc] = true
						field(sc, "", sc)
						continue
					}
					field(sc, s.name, sc)
				}
			}
		case *query.Identifier:
			table, name := "", x.Name
			if i := strings.LastIndexByte(name, '.'); i > 0 {
				table, name = name[:i], name[i+1:]
			}
			n := alias
			if n == "" {
				n = name
			}
			field(n, table, name)
		case *query.QualifiedIdentifier:
			n := alias
			if n == "" {
				n = x.Column
			}
			field(n, x.Table, x.Column)
		default:
			items = append(items, selectNameItem{name: alias})
		}
	}
	return items, true
}

// ambiguousSelectName is find_item_in_list's ambiguity for name.
func ambiguousSelectName(items []selectNameItem, name string) bool {
	found, unaliased, unaliasedTwice := "", "", false
	for _, it := range items {
		if !it.field {
			if it.name != "" && strings.EqualFold(it.name, name) {
				return false // the expression with that alias is the item
			}
			continue
		}
		if strings.EqualFold(it.name, name) {
			if found != "" && found != it.key {
				return true
			}
			found = it.key
			continue
		}
		if strings.EqualFold(it.column, name) {
			if unaliased != "" && unaliased != it.key {
				unaliasedTwice = true
			}
			unaliased = it.key
		}
	}
	return found == "" && unaliasedTwice
}
