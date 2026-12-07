package catalog

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ORDER BY expression names that two sources have (audit #496 of #63).
// MySQL 8.4 and 8.0 resolve a column inside an ORDER BY expression in the
// FROM sources first and in the select list only when no source has it
// (Item_field::fix_fields, resolve_ref_in_select_and_group), so a select
// alias does not settle a name two sources share:
//
//	SELECT a.w AS v FROM dw a JOIN dm b ON a.id = b.id ORDER BY -v
//
// is 1052 "Column 'v' in order clause is ambiguous" when the statement is
// prepared (before any row: COM_STMT_PREPARE, empty tables, WHERE 1 = 0,
// LIMIT 0). Before #63 the alias was substituted; with #63 keeping it out
// of the substitution (orderByExprAliases) the join read one source
// silently. A USING or NATURAL join's merged name counts once
// (staticSourceMerges); a third source with it is #42's 1052
// (checkMergedNameAmbiguity). Names without such an alias are left to the
// runtime as before.

// bindConflict is a column reference of a statement two of its sources
// have, and the clause MySQL names in its 1052.
type bindConflict struct {
	id     *query.Identifier
	clause string
}

// orderByAliasConflicts returns the ORDER BY expression references of
// stmt that #63 reads from the sources although a select alias has their
// name, when two sources have the name: their 1052s. It reads definitions
// only (staticSourceMerges) and returns nil for a source it cannot
// resolve that way, a statement without a join, and the grouped,
// aggregating and DISTINCT statements whose aliases #63 still
// substitutes (orderByReadsSourceFirst). When it finds one it also
// returns the bare names of the select list and WHERE clause, bound
// before ORDER BY, that two sources have, so their 1052 comes first as in
// MySQL (window specifications and nested queries are left to their own
// checks).
func (c *Catalog) orderByAliasConflicts(stmt *query.SelectStmt) []bindConflict {
	if stmt == nil || len(stmt.Joins) == 0 || len(stmt.OrderBy) == 0 || !orderByReadsSourceFirst(stmt) {
		return nil
	}
	aliases := selectAliases(stmt)
	if len(aliases) == 0 {
		return nil
	}
	var refs []*query.Identifier
	for _, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		if _, bare := ob.Expr.(*query.Identifier); bare {
			continue // a bare name is the select item
		}
		for _, id := range unqualifiedColumnIdents(ob.Expr) {
			if _, ok := aliases[toLowerFast(id.Name)]; ok {
				refs = append(refs, id)
			}
		}
	}
	if len(refs) == 0 {
		return nil
	}
	counts, _, ok := c.staticSourceMerges(stmt)
	if !ok {
		return nil
	}
	shared := func(id *query.Identifier) bool { return counts[toLowerFast(id.Name)] >= 2 }
	var out []bindConflict
	for _, id := range refs {
		if shared(id) {
			out = append(out, bindConflict{id, "order clause"})
		}
	}
	if len(out) == 0 {
		return nil
	}
	var earlier []bindConflict
	add := func(e query.Expression, clause string) {
		inWindow := map[*query.Identifier]bool{}
		for _, spec := range windowSpecOrder(windowsOf(e)) {
			for _, id := range unqualifiedColumnIdents(spec) {
				inWindow[id] = true
			}
		}
		for _, id := range unqualifiedColumnIdents(e) {
			if !inWindow[id] && shared(id) {
				earlier = append(earlier, bindConflict{id, clause})
			}
		}
	}
	for _, col := range stmt.Columns {
		add(col, "field list")
	}
	if stmt.Where != nil {
		add(stmt.Where, "where clause")
	}
	return append(earlier, out...)
}

// noteOrderByAliasConflicts notes in b the 1052 of each conflict
// orderByAliasConflicts returns.
func noteOrderByAliasConflicts(conflicts []bindConflict, b *bindErrors) {
	for _, cf := range conflicts {
		b.note(cf.id, fmt.Errorf("ambiguous column name: %s in %s", cf.id.Name, cf.clause))
	}
}
