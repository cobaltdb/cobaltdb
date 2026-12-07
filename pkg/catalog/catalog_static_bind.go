package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// StaticBindError returns the first column binding error MySQL reports for
// one query block, from definitions alone (#74): it runs nothing and reads
// no row. The engine asks it for the blocks MySQL binds before a block
// whose qualified star names no source, so that an earlier block's 1054
// or 1052 is reported instead of the later 1051, as MySQL 8.4 and 8.0
// bind query blocks in order (UNION branches left to right, FROM-clause
// derived tables and referenced CTEs before their block's select list).
//
// The clauses are checked in MySQL's order, which both pins show: USING
// columns ('from clause': each must be a column of the tables before the
// join and of the joined table), the select list, WHERE, the ON
// conditions, GROUP BY, HAVING, ORDER BY, then the windows' PARTITION BY
// and ORDER BY. Unqualified names must be one source's column (two make
// the field list's or WHERE's 1052; under USING/NATURAL joins merged
// names are not decided); GROUP BY, HAVING and ORDER BY also take select
// aliases, windows do not. A block or clause this cannot decide - sources
// whose columns are not known statically (isCTE names, JSON_TABLE,
// LATERAL, join groups, expression columns of derived sources, the
// parser's __derived_n wrappers), nested
// queries, or windows outside the select list and ORDER BY, before an
// error - returns nil: no error is claimed.
func (c *Catalog) StaticBindError(stmt *query.SelectStmt, isCTE func(name string) bool) error {
	if stmt == nil || stmt.From == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	refs := []*query.TableRef{stmt.From}
	merged := false // USING/NATURAL joins merge same-named columns
	for _, j := range stmt.Joins {
		if j == nil || j.Table == nil {
			return nil
		}
		if len(j.Using) > 0 || j.Natural {
			merged = true
		}
		refs = append(refs, j.Table)
	}
	sources := map[string]map[string]bool{} // qualifier -> lower-cased columns
	ordered := make([]map[string]bool, 0, len(refs))
	counts := map[string]int{} // lower-cased column -> sources having it
	for _, ref := range refs {
		if ref.Subquery == nil && ref.SubqueryStmt == nil && isCTE != nil && isCTE(ref.Name) {
			return nil
		}
		if strings.HasPrefix(ref.Alias, "__derived_") {
			// The parser's wrapper of a parenthesized query or of a set
			// operation ordered by expressions: its names are the inner
			// query's (`ORDER BY d.id` of a UNION is MySQL's 1250).
			return nil
		}
		names, ok := c.staticSourceColumns(ref)
		if !ok {
			return nil
		}
		qualifier := ref.Alias
		if qualifier == "" {
			qualifier = ref.Name
			if i := strings.LastIndexByte(qualifier, '.'); i >= 0 {
				qualifier = qualifier[i+1:]
			}
		}
		qualifier = strings.ToLower(qualifier)
		if _, dup := sources[qualifier]; dup || qualifier == "" {
			return nil // MySQL's 1066, reported elsewhere
		}
		cols := make(map[string]bool, len(names))
		for _, n := range names {
			if strings.Contains(n, "(") {
				return nil // an expression column named by its text in MySQL
			}
			lower := strings.ToLower(n)
			if !cols[lower] {
				cols[lower] = true
				counts[lower]++
			}
		}
		sources[qualifier] = cols
		ordered = append(ordered, cols)
	}
	// USING columns are bound with the FROM clause, before anything else.
	for i, j := range stmt.Joins {
		for _, u := range j.Using {
			lower := strings.ToLower(u)
			before := 0
			for _, cols := range ordered[:i+1] {
				if cols[lower] {
					before++
				}
			}
			if before > 1 {
				return nil // merged by an earlier USING, or MySQL's 1052
			}
			if before == 0 || !ordered[i+1][lower] {
				return fmt.Errorf("Unknown column '%s' in 'from clause'", u) //nolint:staticcheck // MySQL's message (1054)
			}
		}
	}
	aliases := map[string]bool{}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok && a.Alias != "" {
			aliases[strings.ToLower(a.Alias)] = true
		}
	}
	var windows []*query.WindowExpr
	// check returns (error, decided): decided is false when the expression
	// holds something this cannot bind statically. With windowsAllowed the
	// windows' PARTITION BY and ORDER BY names are left for the window
	// pass (MySQL binds them after the block's ORDER BY).
	check := func(e query.Expression, where string, takesAliases, windowsAllowed bool) (error, bool) {
		if e == nil {
			return nil, true
		}
		if hasSubqueriesInExpr(e) {
			return nil, false
		}
		var found []*query.WindowExpr
		query.CollectWindowExprs(e, &found)
		deferred := map[query.Expression]bool{}
		if len(found) > 0 {
			if !windowsAllowed {
				return nil, false
			}
			for _, w := range found {
				for _, p := range w.PartitionBy {
					walkColumnRefs(p, func(n query.Expression) { deferred[n] = true })
				}
				for _, ob := range w.OrderBy {
					if ob != nil {
						walkColumnRefs(ob.Expr, func(n query.Expression) { deferred[n] = true })
					}
				}
			}
			windows = append(windows, found...)
		}
		var first error
		decided := true
		walkColumnRefs(e, func(n query.Expression) {
			if first != nil || !decided || deferred[n] {
				return
			}
			switch x := n.(type) {
			case *query.Identifier:
				if strings.HasPrefix(x.Name, "@") || strings.Contains(x.Name, ".") {
					return
				}
				lower := strings.ToLower(x.Name)
				if takesAliases && aliases[lower] {
					return
				}
				switch counts[lower] {
				case 0:
					first = fmt.Errorf("Unknown column '%s' in '%s'", x.Name, where) //nolint:staticcheck // MySQL's message (1054)
				case 1:
				default:
					switch {
					case merged, where == "window partition by", where == "window order by":
						decided = false // a merged column, or one a window finds in the select list
					case !takesAliases:
						first = fmt.Errorf("ambiguous column name: %s in %s", x.Name, where)
					}
				}
			case *query.QualifiedIdentifier:
				if x.Column == "*" {
					return
				}
				cols, ok := sources[strings.ToLower(x.Table)]
				if !ok || !cols[strings.ToLower(x.Column)] {
					first = fmt.Errorf("Unknown column '%s.%s' in '%s'", x.Table, x.Column, where) //nolint:staticcheck // MySQL's message (1054)
				}
			}
		})
		return first, decided
	}
	type clause struct {
		exprs          []query.Expression
		where          string
		takesAliases   bool
		windowsAllowed bool
	}
	clauses := []clause{
		{stmt.Columns, "field list", false, true},
		{[]query.Expression{stmt.Where}, "where clause", false, false},
	}
	var on []query.Expression
	for _, j := range stmt.Joins {
		on = append(on, j.Condition)
	}
	clauses = append(clauses,
		clause{on, "on clause", false, false},
		clause{stmt.GroupBy, "group statement", true, false},
		clause{[]query.Expression{stmt.Having}, "having clause", true, false},
	)
	var orderBy []query.Expression
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			orderBy = append(orderBy, ob.Expr)
		}
	}
	clauses = append(clauses, clause{orderBy, "order clause", true, true})
	for _, cl := range clauses {
		for _, e := range cl.exprs {
			if a, ok := e.(*query.AliasExpr); ok {
				e = a.Expr
			}
			if _, isStar := e.(*query.StarExpr); isStar {
				continue
			}
			err, decided := check(e, cl.where, cl.takesAliases, cl.windowsAllowed)
			if err != nil {
				return err
			}
			if !decided {
				return nil
			}
		}
	}
	for _, w := range windows {
		for _, p := range w.PartitionBy {
			if err, decided := check(p, "window partition by", false, false); err != nil || !decided {
				return err
			}
		}
		for _, ob := range w.OrderBy {
			if ob == nil {
				continue
			}
			if err, decided := check(ob.Expr, "window order by", false, false); err != nil || !decided {
				return err
			}
		}
	}
	return nil
}

// StaticSetOpOrderError returns MySQL's 1054 for an ORDER BY of a set
// operation naming no column of its result (#74), from definitions alone:
// the result's columns are named by the first SELECT's items (an alias
// hides the column's own name) and a position must be one of them, as
// both pins show ("Unknown column 'nosuch' in 'order clause'",
// "Unknown column '2' in 'order clause'"). A first SELECT whose names are
// not plain (stars, expressions) and qualified names (MySQL's 1250) are
// not decided: nil.
func StaticSetOpOrderError(stmt *query.UnionStmt) error {
	if stmt == nil || len(stmt.OrderBy) == 0 {
		return nil
	}
	first := leftmostSelect(stmt)
	if first == nil {
		return nil
	}
	names := map[string]bool{}
	for _, col := range first.Columns {
		switch x := col.(type) {
		case *query.AliasExpr:
			names[strings.ToLower(x.Alias)] = true
		case *query.Identifier:
			names[strings.ToLower(x.Name)] = true
		case *query.QualifiedIdentifier:
			if x.Column == "*" {
				return nil
			}
			names[strings.ToLower(x.Column)] = true
		default:
			return nil
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		switch x := ob.Expr.(type) {
		case *query.Identifier:
			if strings.HasPrefix(x.Name, "@") || strings.Contains(x.Name, ".") {
				return nil
			}
			if !names[strings.ToLower(x.Name)] {
				return fmt.Errorf("Unknown column '%s' in 'order clause'", x.Name) //nolint:staticcheck // MySQL's message (1054)
			}
		case *query.NumberLiteral:
			n, err := strconv.Atoi(x.Raw)
			if err != nil || n < 1 {
				return nil
			}
			if n > len(first.Columns) {
				return fmt.Errorf("Unknown column '%d' in 'order clause'", n) //nolint:staticcheck // MySQL's message (1054)
			}
		default:
			return nil
		}
	}
	return nil
}
