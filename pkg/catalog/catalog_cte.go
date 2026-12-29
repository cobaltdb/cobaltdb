package catalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// maxRecursiveCTEDepth is @@cte_max_recursion_depth's default.
const maxRecursiveCTEDepth = 1000

// maxRecursiveCTERows bounds the rows a recursive CTE holds in memory
// (MySQL has no such limit; a million-row series is allowed). A variable
// so tests can lower it.
var maxRecursiveCTERows = 1000000

var cteRecursionDepths sync.Map // goroutine id -> int (BindCTEMaxRecursionDepth)

// BindCTEMaxRecursionDepth sets the statement's recursive CTE iteration
// limit (the session's @@cte_max_recursion_depth) on the calling
// goroutine until the returned function runs.
func BindCTEMaxRecursionDepth(n int) func() {
	gid := goroutineID()
	prev, had := cteRecursionDepths.Load(gid)
	cteRecursionDepths.Store(gid, n)
	return func() {
		if had {
			cteRecursionDepths.Store(gid, prev)
			return
		}
		cteRecursionDepths.Delete(gid)
	}
}

var groupConcatMaxLens sync.Map // goroutine id -> int (BindGroupConcatMaxLen)

// BindGroupConcatMaxLen sets the statement's GROUP_CONCAT result limit in
// bytes (the session's @@group_concat_max_len, 1024 by default) on the
// calling goroutine until the returned function runs. Unbound
// (embedded calls without a session) results are not cut.
func BindGroupConcatMaxLen(n int) func() {
	gid := goroutineID()
	prev, had := groupConcatMaxLens.Load(gid)
	groupConcatMaxLens.Store(gid, n)
	return func() {
		if had {
			groupConcatMaxLens.Store(gid, prev)
			return
		}
		groupConcatMaxLens.Delete(gid)
	}
}

// BoundGroupConcatMaxLen is the group_concat_max_len bound to the calling
// goroutine's statement (BindGroupConcatMaxLen), else MySQL's default 1024.
func BoundGroupConcatMaxLen() int {
	if v, ok := groupConcatMaxLens.Load(goroutineID()); ok {
		return v.(int)
	}
	return 1024
}

// capGroupConcat joins a GROUP_CONCAT's parts and cuts the result to the
// bound group_concat_max_len bytes, at a character boundary, warning as
// MySQL does: 1260 "Row n was cut by GROUP_CONCAT()", n the row whose
// value passed the limit (it was always 1).
func capGroupConcat(parts []string, sep string) string {
	s := strings.Join(parts, sep)
	v, ok := groupConcatMaxLens.Load(goroutineID())
	if !ok {
		return s
	}
	limit := v.(int)
	if limit < 0 || len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	row, total := len(parts), 0
	for i, p := range parts {
		if i > 0 {
			total += len(sep)
		}
		total += len(p)
		if total > limit {
			row = i + 1
			break
		}
	}
	noteWarning(fmt.Errorf("Row %d was cut by GROUP_CONCAT()", row)) //nolint:staticcheck // MySQL's message (1260)
	return s[:cut]
}

// cteMaxRecursionDepth is the bound iteration limit, else the default.
func cteMaxRecursionDepth() int {
	if v, ok := cteRecursionDepths.Load(goroutineID()); ok {
		return v.(int)
	}
	return maxRecursiveCTEDepth
}

// applyCTEColumnAliases replaces the produced column names with a CTE's
// explicit column-name list. The list is only applied when its length matches
// the produced column count: a mismatch is left unchanged so the query keeps
// the inner aliases rather than silently renaming a subset of columns or
// inventing names for columns that do not exist.
func applyCTEColumnAliases(cols, cteColumns []string) ([]string, error) {
	if len(cteColumns) == 0 {
		return cols, nil
	}
	if len(cteColumns) != len(cols) {
		// MySQL's 1353 (a select list with *, which the parser could not
		// count: WITH c(a) AS (SELECT * FROM t2)).
		return nil, fmt.Errorf("In definition of view, derived table or common table expression, SELECT list and column names list have different column counts") //nolint:staticcheck // MySQL's message (1353)
	}
	renamed := make([]string, len(cols))
	copy(renamed, cteColumns)
	return renamed, nil
}

// ExecuteCTEWithContext executes a query with CTEs under the caller's
// row-level security identity. ExecuteCTE took no context, so every CTE body
// and the outer query ran with whatever rlsCtx was left on the catalog
// (usually nil): an aggregate over a CTE then skipped RLS and summed other
// users' rows. The context is installed for the whole statement under the
// exclusive lock, exactly like SelectWithContext.
func (c *Catalog) ExecuteCTEWithContext(ctx context.Context, stmt *query.SelectStmtWithCTE, args []interface{}) ([]string, [][]interface{}, error) {
	defer c.bindSubqueryCache()()
	defer c.bindRLSCtx(ctx)()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.executeCTELocked(stmt, args)
}

// ExecuteCTE executes a query with CTEs.
func (c *Catalog) ExecuteCTE(stmt *query.SelectStmtWithCTE, args []interface{}) ([]string, [][]interface{}, error) {
	defer c.bindSubqueryCache()()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.executeCTELocked(stmt, args)
}

// executeCTELocked is ExecuteCTE's body. Must be called with c.mu held.
func (c *Catalog) executeCTELocked(stmt *query.SelectStmtWithCTE, args []interface{}) ([]string, [][]interface{}, error) {
	// A HAVING column outside the SELECT and GROUP BY lists is 1054
	// (catalog_having_names.go): the CTE bodies and the main query.
	if err := c.checkHavingNamesIn(stmt); err != nil {
		return nil, nil, err
	}
	if err := c.checkCTEGroupBlocks(stmt); err != nil {
		return nil, nil, err
	}
	// Store original views temporarily
	originalViews := make(map[string]*query.SelectStmt)
	seenCTENames := make(map[string]bool)

	// Initialize CTE results map if needed
	if c.cteResults == nil {
		c.cteResults = make(map[string]*cteResultSet)
	}
	// Track which CTE results we create so we can clean up
	var createdCTEResults []string
	var createdCTEViews []string
	// CTE views and materialized results belong to this statement, including
	// when a later CTE fails before the main SELECT can run.
	defer func() {
		for _, name := range createdCTEViews {
			if orig, exists := originalViews[name]; exists {
				c.views[name] = orig
			} else {
				delete(c.views, name)
			}
		}
		for _, name := range createdCTEResults {
			delete(c.cteResults, name)
		}
	}()

	// Register CTEs as temporary views or execute recursive CTEs
	for _, cte := range stmt.CTEs {
		cteName := toLowerFast(cte.Name)

		// Check for duplicates
		if seenCTENames[cteName] {
			return nil, nil, fmt.Errorf("Not unique table/alias: '%s'", cte.Name) //nolint:staticcheck // MySQL's message (1066)
		}
		seenCTENames[cteName] = true
		if err := c.cteDuplicateColumn(cte); err != nil {
			return nil, nil, err
		}

		// Save original view if exists
		if orig, exists := c.views[cte.Name]; exists {
			originalViews[cte.Name] = orig
		}

		// Check if this is a recursive CTE with UNION ALL
		if stmt.IsRecursive {
			if unionStmt, ok := cte.Query.(*query.UnionStmt); ok {
				// Execute recursive CTE
				err := c.executeRecursiveCTE(cte.Name, cteName, cte.Columns, unionStmt, args)
				if err != nil {
					// Clean up on error
					delete(c.cteResults, cteName)
					return nil, nil, err
				}
				createdCTEResults = append(createdCTEResults, cteName)
				continue
			}
		}

		// Non-recursive CTE: register as a view or execute as union
		if selectQuery, ok := cte.Query.(*query.SelectStmt); ok && selectReadsTable(selectQuery, strings.ToLower(cte.Name)) {
			// A CTE naming itself without a UNION: under RECURSIVE MySQL's
			// 3573; otherwise the name in its body is the table of that
			// name, so the body runs before the CTE exists (registered as
			// a view, it was inlined into itself until the stack overflowed).
			if stmt.IsRecursive {
				return nil, nil, fmt.Errorf("Recursive Common Table Expression '%s' should contain a UNION", cte.Name) //nolint:staticcheck // MySQL's message (3573)
			}
			cols, rows, err := c.selectBlock(selectQuery, args)
			if err != nil {
				return nil, nil, err
			}
			if cols, err = applyCTEColumnAliases(derivedColumnNames(selectQuery, cols), cte.Columns); err != nil {
				return nil, nil, err
			}
			c.cteResults[cteName] = &cteResultSet{columns: cols, rows: rows, collations: c.resultCollations(selectQuery)}
			createdCTEResults = append(createdCTEResults, cteName)
		} else if selectQuery, ok := cte.Query.(*query.SelectStmt); ok {
			createdCTEViews = append(createdCTEViews, cte.Name)
			// Register the view with the DECLARED column names applied. The view
			// is inlined by tryViewSelect (catalog_core.go) whenever the main
			// query references it as a FROM - including a JOIN - and that inline
			// merge copies view.From, so without this the reference resolved
			// against the inner SELECT's own column names instead of the WITH
			// clause's, and ON c.x never bound.
			//
			// Aliasing the view's projections also makes tryViewSelect's
			// viewIsComplex check (it treats any *query.AliasExpr as complex)
			// take the materialization branch, which registers the result in the
			// per-query overlay under the declared names - the path the JOIN
			// actually reads. Materialization below still uses the original
			// selectQuery, so applyCTEColumnAliases stays a no-op-safe rename.
			viewQuery := selectQuery
			if len(cte.Columns) == len(selectQuery.Columns) {
				aliased := *selectQuery
				aliased.Columns = make([]query.Expression, len(selectQuery.Columns))
				for i, col := range selectQuery.Columns {
					if _, already := col.(*query.AliasExpr); already {
						aliased.Columns[i] = col
						continue
					}
					aliased.Columns[i] = &query.AliasExpr{Expr: col, Alias: cte.Columns[i]}
				}
				viewQuery = &aliased
			}
			c.views[cte.Name] = viewQuery
			// Materialize CTE results so subsequent CTEs can reference them.
			//
			// An explicit CTE column list must be applied here too: the plain-SELECT
			// path used to materialize only when more than one CTE was present, so
			// with a single CTE the main query resolved the name through the
			// registered view and was exposed the inner SELECT's own column aliases
			// instead of the declared ones. Materializing whenever a column list is
			// present makes selectLockedInternal's CTE lookup (which runs before the
			// view lookup) consume the renamed result, and also lets later CTEs
			// reference the declared names.
			if len(stmt.CTEs) > 1 || len(cte.Columns) > 0 {
				cols, rows, err := c.selectBlock(selectQuery, args)
				if err != nil {
					return nil, nil, fmt.Errorf("CTE %s: %w", cte.Name, err)
				}
				if cols, err = applyCTEColumnAliases(derivedColumnNames(selectQuery, cols), cte.Columns); err != nil {
					return nil, nil, err
				}
				c.cteResults[cteName] = &cteResultSet{columns: cols, rows: rows, collations: c.resultCollations(selectQuery)}
				createdCTEResults = append(createdCTEResults, cteName)
			}
		} else if unionQuery, ok := cte.Query.(*query.UnionStmt); ok {
			// Execute UNION query and store results in cteResults
			cols, rows, err := c.executeCTEUnion(unionQuery, args)
			if err != nil {
				return nil, nil, fmt.Errorf("CTE %s: %w", cte.Name, err)
			}
			if cols, err = applyCTEColumnAliases(derivedColumnNames(unionQuery, cols), cte.Columns); err != nil {
				return nil, nil, err
			}
			c.cteResults[cteName] = &cteResultSet{
				columns:    cols,
				rows:       rows,
				collations: c.resultCollations(unionQuery),
			}
			createdCTEResults = append(createdCTEResults, cteName)
		}
	}

	// Execute the main query (already holding lock)
	columns, rows, err := c.selectBlock(stmt.Select, args)

	return columns, rows, err
}

func (c *Catalog) executeDerivedTable(ref *query.TableRef, args []interface{}) ([]string, [][]interface{}, error) {
	cols, rows, err := c.executeDerivedTableRows(ref, args)
	if err == nil {
		var stmt query.Statement = ref.Subquery
		if ref.SubqueryStmt != nil {
			stmt = ref.SubqueryStmt
		}
		cols = derivedColumnNames(stmt, cols)
		err = duplicateDerivedColumn(ref, cols)
	}
	return cols, rows, err
}

// cteDuplicateColumn is MySQL's 1060 for a CTE two of whose columns have
// one name, as its column list or select items name them (a star over
// base tables and joins without USING/NATURAL by their visible columns;
// other stars are left to the read).
func (c *Catalog) cteDuplicateColumn(cte *query.CTEDef) error {
	names := cte.Columns
	if len(names) == 0 {
		sel := firstSetOpBranch(cte.Query)
		if sel == nil {
			return nil
		}
		for i, item := range sel.Columns {
			switch x := item.(type) {
			case *query.AliasExpr:
				names = append(names, x.Alias)
			case *query.Identifier:
				names = append(names, x.Name)
			case *query.QualifiedIdentifier:
				names = append(names, x.Column)
			case *query.StarExpr:
				cols, ok := c.starColumnNames(sel, x.Table)
				if !ok {
					return nil
				}
				names = append(names, cols...)
			default:
				if len(sel.ColumnText) == len(sel.Columns) && sel.ColumnText[i] != "" {
					names = append(names, sel.ColumnText[i])
				}
			}
		}
	}
	return duplicateDerivedColumn(&query.TableRef{Alias: cte.Name}, names)
}

// starColumnNames lists the visible columns a star (qualified by
// qualifier, or not) of sel names when every table it reads is a base
// table joined without USING or NATURAL; ok false otherwise.
func (c *Catalog) starColumnNames(sel *query.SelectStmt, qualifier string) ([]string, bool) {
	if sel.From == nil {
		return nil, false
	}
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		if j == nil || j.Table == nil || j.Natural || len(j.Using) > 0 {
			return nil, false
		}
		refs = append(refs, j.Table)
	}
	var names []string
	for _, ref := range refs {
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral {
			return nil, false
		}
		if qualifier != "" && refAlias(ref) != qualifier {
			continue
		}
		table, err := c.getTableLocked(ref.Name)
		if err != nil {
			return nil, false
		}
		for _, col := range table.Columns {
			if !col.Invisible && !col.Hidden {
				names = append(names, col.Name)
			}
		}
	}
	return names, true
}

// duplicateDerivedColumn is MySQL's 1060 for a derived table two of whose
// columns have one name (any case: SELECT * FROM (SELECT 1 a, 2 A) t,
// a star over a join, a column list (x, x)). The parser's own wrappers of
// parenthesized queries (__derived_n) are no derived tables of the
// statement, nor are join groups, whose columns carry their table.
func duplicateDerivedColumn(ref *query.TableRef, cols []string) error {
	if len(cols) < 2 || strings.HasPrefix(ref.Alias, "__derived_") || ref.JoinGroup != nil {
		return nil
	}
	seen := make(map[string]bool, len(cols))
	for _, col := range cols {
		key := strings.ToLower(col)
		if seen[key] {
			return fmt.Errorf("Duplicate column name '%s'", col) //nolint:staticcheck // MySQL's message (1060)
		}
		seen[key] = true
	}
	return nil
}

// derivedColumnNames names the unaliased expression columns of a derived
// table or CTE after their text, as MySQL does (SELECT * FROM (SELECT
// id + 1, 'lit') t has columns `id + 1` and `lit`; they were `expr` and
// column_1), from the first SELECT of a set operation.
func derivedColumnNames(stmt query.Statement, cols []string) []string {
	if w, ok := stmt.(*query.SelectStmtWithCTE); ok {
		stmt = w.Select
	}
	sel := firstSetOpBranch(stmt)
	if sel == nil || len(sel.ColumnText) != len(sel.Columns) || len(cols) != len(sel.Columns) {
		return cols
	}
	var out []string
	for i, text := range sel.ColumnText {
		if _, aliased := sel.Columns[i].(*query.AliasExpr); aliased || text == "" || text == cols[i] {
			continue // an alias (also a derived column list's) names it
		}
		if out == nil {
			out = append([]string(nil), cols...)
		}
		out[i] = text
	}
	if out == nil {
		return cols
	}
	return out
}

func (c *Catalog) executeDerivedTableRows(ref *query.TableRef, args []interface{}) ([]string, [][]interface{}, error) {
	if ref.SubqueryStmt != nil {
		switch s := ref.SubqueryStmt.(type) {
		case *query.UnionStmt:
			return c.executeCTEUnion(s, args)
		case *query.SelectStmt:
			return c.selectBlock(s, args)
		case *query.SelectStmtWithCTE:
			return c.executeNestedCTE(s, args)
		default:
			return nil, nil, fmt.Errorf("unsupported derived table statement type: %T", ref.SubqueryStmt)
		}
	}
	if ref.Subquery != nil {
		return c.selectBlock(ref.Subquery, args)
	}
	return nil, nil, fmt.Errorf("derived table has no subquery")
}

func (c *Catalog) executeCTEUnion(stmt *query.UnionStmt, args []interface{}) ([]string, [][]interface{}, error) {
	c.noteSetOpRoot(stmt)
	// INTERSECT and EXCEPT hold the right side's keys, not its rows
	// (catalog_set_op_stream.go).
	if (stmt.Op == query.SetOpIntersect || stmt.Op == query.SetOpExcept) && !unionStreamOff.Load() {
		var cols []string
		var rows [][]interface{}
		if err := c.eachSetOpBatch(stmt, args, func(bc []string, batch [][]interface{}) error {
			cols = bc
			rows = append(rows, batch...)
			return nil
		}); err != nil {
			return nil, nil, err
		}
		rows, err := applySetOpOrderLimit(rows, cols, stmt, args, c.setOpFolds(stmt))
		if err != nil {
			return nil, nil, err
		}
		return cols, rows, nil
	}
	// Execute left side
	var leftCols []string
	var leftRows [][]interface{}
	var err error
	switch l := stmt.Left.(type) {
	case *query.SelectStmt:
		leftCols, leftRows, err = c.selectBlock(l, args)
	case *query.UnionStmt:
		leftCols, leftRows, err = c.executeCTEUnion(l, args)
	default:
		return nil, nil, fmt.Errorf("unsupported left side of UNION in CTE: %T", stmt.Left)
	}
	if err != nil {
		return nil, nil, err
	}
	// UNION (distinct) streams its right side into a hashed row set
	// (catalog_union_stream.go).
	if stmt.Op != query.SetOpIntersect && stmt.Op != query.SetOpExcept && !stmt.All && !unionStreamOff.Load() {
		folds := c.setOpFolds(stmt)
		rightCols, rows, err := c.unionDistinct(stmt, leftCols, leftRows, args, folds)
		if err != nil {
			return nil, nil, err
		}
		if len(leftCols) != len(rightCols) {
			return nil, nil, ErrSetOpColumnCount
		}
		rows, err = applySetOpOrderLimit(rows, leftCols, stmt, args, folds)
		if err != nil {
			return nil, nil, err
		}
		return leftCols, rows, nil
	}

	// Execute right side
	var rightCols []string
	var rightRows [][]interface{}
	switch r := stmt.Right.(type) {
	case *query.SelectStmt:
		rightCols, rightRows, err = c.selectBlock(r, args)
	case *query.UnionStmt:
		rightCols, rightRows, err = c.executeCTEUnion(r, args)
	default:
		return nil, nil, fmt.Errorf("unsupported right side of UNION in CTE: %T", stmt.Right)
	}
	if err != nil {
		return nil, nil, err
	}
	if len(leftCols) != len(rightCols) {
		return nil, nil, ErrSetOpColumnCount
	}
	leftRows, rightRows = c.textSetOpSides(stmt, len(leftCols), leftRows, rightRows)
	if widen := c.setOpDateWidening(stmt); widen != nil {
		// DATE values of a DATETIME column (catalog_set_op_dates.go).
		hybridLeft, hybridRight := HybridSetOpItems(stmt.Left), HybridSetOpItems(stmt.Right)
		for s, side := range [][][]interface{}{leftRows, rightRows} {
			hybrid, base := hybridLeft, 0
			if s == 1 {
				hybrid, base = hybridRight, len(leftRows)
			}
			for i, row := range side {
				if hybrid != nil {
					row = zeroHybridDates(row, widen, hybrid, stmt, base+i+1)
				}
				side[i] = widenDates(row, widen)
			}
		}
	}

	// Combine results based on set operation type, comparing rows under
	// their columns' collations.
	folds := c.setOpFolds(stmt)
	var allRows [][]interface{}

	switch {
	case stmt.All && stmt.Op != query.SetOpUnion:
		// INTERSECT ALL and EXCEPT ALL: each distinct left key's first row,
		// in first-appearance order, min(left, right) or left - right
		// times (catalog_set_op_stream.go).
		rightCount := make(map[string]int64)
		for _, row := range rightRows {
			rightCount[rowKeyForDedup(FoldRowForCompare(row, folds))]++
		}
		var keys []string
		leftCount := make(map[string]int64)
		firstRow := make(map[string][]interface{})
		for _, row := range leftRows {
			key := rowKeyForDedup(FoldRowForCompare(row, folds))
			if leftCount[key] == 0 {
				keys = append(keys, key)
				firstRow[key] = row
			}
			leftCount[key]++
		}
		for _, key := range keys {
			n := leftCount[key]
			if stmt.Op == query.SetOpIntersect {
				n = minInt64(n, rightCount[key])
			} else {
				n -= rightCount[key]
			}
			for j := int64(0); j < n; j++ {
				row := firstRow[key]
				if j > 0 {
					row = append([]interface{}(nil), row...)
				}
				allRows = append(allRows, row)
			}
		}
	case stmt.Op == query.SetOpIntersect:
		// INTERSECT keeps the rows found on both sides.
		rightCount := make(map[string]int)
		for _, row := range rightRows {
			rightCount[rowKeyForDedup(FoldRowForCompare(row, folds))]++
		}
		seen := make(map[string]bool)
		for _, row := range leftRows {
			key := rowKeyForDedup(FoldRowForCompare(row, folds))
			if rightCount[key] > 0 && !seen[key] {
				seen[key] = true
				allRows = append(allRows, row)
			}
		}
	case stmt.Op == query.SetOpExcept:
		// EXCEPT keeps the left rows absent on the right.
		rightCount := make(map[string]int)
		for _, row := range rightRows {
			rightCount[rowKeyForDedup(FoldRowForCompare(row, folds))]++
		}
		seen := make(map[string]bool)
		for _, row := range leftRows {
			key := rowKeyForDedup(FoldRowForCompare(row, folds))
			if rightCount[key] == 0 && !seen[key] {
				seen[key] = true
				allRows = append(allRows, row)
			}
		}
	default:
		// UNION / UNION ALL
		if stmt.All {
			allRows = make([][]interface{}, 0, len(leftRows)+len(rightRows))
			allRows = append(allRows, leftRows...)
			allRows = append(allRows, rightRows...)
		} else {
			seen := make(map[string]bool)
			allRows = make([][]interface{}, 0, len(leftRows)+len(rightRows))
			for _, row := range leftRows {
				key := rowKeyForDedup(FoldRowForCompare(row, folds))
				if !seen[key] {
					seen[key] = true
					allRows = append(allRows, row)
				}
			}
			for _, row := range rightRows {
				key := rowKeyForDedup(FoldRowForCompare(row, folds))
				if !seen[key] {
					seen[key] = true
					allRows = append(allRows, row)
				}
			}
		}
	}

	// The set operation's own ORDER BY / LIMIT / OFFSET (parsed onto the
	// UnionStmt) were ignored here, so a derived table or CTE such as
	// (SELECT ... UNION SELECT ... ORDER BY 1 LIMIT 1) returned every row.
	allRows, err = applySetOpOrderLimit(allRows, leftCols, stmt, args, folds)
	if err != nil {
		return nil, nil, err
	}
	return leftCols, allRows, nil
}

func (c *Catalog) executeRecursiveCTE(name string, nameLower string, cteColumns []string, unionStmt *query.UnionStmt, args []interface{}) error {
	// MySQL's members: the SELECTs of the UNION that do not read the CTE
	// are anchors, run once; those that read it are recursive, run on the
	// rows of the previous iteration (several of each are allowed).
	if len(unionStmt.OrderBy) > 0 {
		return errCTEOrderByOverUnion
	}
	members, distinct, ok := recursiveCTEMembers(unionStmt)
	if !ok {
		return fmt.Errorf("recursive CTE member must be a SELECT statement")
	}
	var anchors, recursives []*query.SelectStmt
	for _, m := range members {
		if selectReadsTable(m, nameLower) {
			if selectAggregatesOrWindows(m) {
				return errCTERecursiveAggregation(name)
			}
			if !recursiveTableReadOnce(m, nameLower) {
				return fmt.Errorf("In recursive query block of Recursive Common Table Expression '%s', the recursive table must be referenced only once, and not in any subquery", name) //nolint:staticcheck // MySQL's message (3577)
			}
			recursives = append(recursives, m)
		} else {
			if len(recursives) > 0 {
				return fmt.Errorf("recursive CTE %s: an anchor member follows a recursive one", name)
			}
			anchors = append(anchors, m)
		}
	}
	if len(anchors) == 0 {
		return fmt.Errorf("Recursive Common Table Expression '%s' should have one or more non-recursive query blocks followed by one or more recursive ones", name) //nolint:staticcheck // MySQL's message (3573)
	}
	// LIMIT/OFFSET over the UNION stop the recursion once enough rows
	// exist (MySQL 8.0.19+); without them a LIMIT ran to the depth limit.
	rowCap := -1
	if unionStmt.Limit != nil {
		n, err := setOpCount(unionStmt.Limit, args, "LIMIT")
		if err != nil {
			return err
		}
		rowCap = n
		if unionStmt.Offset != nil {
			off, err := setOpCount(unionStmt.Offset, args, "OFFSET")
			if err != nil {
				return err
			}
			rowCap += off
		}
	}
	anchorStmt := anchors[0]

	// Step 1: Execute the anchor members
	anchorCols, anchorRows, err := c.selectBlock(anchorStmt, args)
	if err != nil {
		return fmt.Errorf("anchor member: %w", err)
	}
	for _, a := range anchors[1:] {
		_, more, err := c.selectBlock(a, args)
		if err != nil {
			return fmt.Errorf("anchor member: %w", err)
		}
		anchorRows = append(anchorRows, more...)
	}
	if len(anchorRows) > maxRecursiveCTERows {
		return fmt.Errorf("recursive CTE row limit exceeded: %d > %d", len(anchorRows), maxRecursiveCTERows)
	}

	// Use CTE-defined column names if provided, otherwise use anchor's column names
	cteCols := anchorCols
	if len(cteColumns) > 0 && len(cteColumns) <= len(anchorCols) {
		cteCols = make([]string, len(anchorCols))
		copy(cteCols, anchorCols)
		copy(cteCols, cteColumns)
	}

	// The anchor gives the columns their collations, as in MySQL (an
	// ORDER BY of the result folds a case-insensitive path).
	collations := c.resultCollations(anchorStmt)

	// UNION (without ALL) requires the recursive member's output to be
	// deduplicated against all rows already produced, and the recursion to stop
	// once no NEW distinct rows appear. Without this, a cyclic/convergent
	// recursive UNION never terminates (it re-derives already-seen rows every
	// iteration) and hits the depth limit, or emits duplicate rows.
	var seen map[string]bool
	if distinct {
		seen = make(map[string]bool, len(anchorRows))
		deduped := make([][]interface{}, 0, len(anchorRows))
		for _, row := range anchorRows {
			key := rowKeyForDedup(row)
			if !seen[key] {
				seen[key] = true
				deduped = append(deduped, row)
			}
		}
		anchorRows = deduped
	}

	// Step 2: Iteratively execute recursive member
	// Accumulate all results
	allRows := make([][]interface{}, len(anchorRows))
	copy(allRows, anchorRows)

	// Working table: rows from the last iteration
	workingRows := anchorRows
	completed := false

	limit := cteMaxRecursionDepth()
	for depth := 0; depth < limit; depth++ {
		if len(workingRows) == 0 || (rowCap >= 0 && len(allRows) >= rowCap) {
			completed = true
			break
		}

		// Store current working set as CTE result so recursive member can reference it
		c.cteResults[nameLower] = &cteResultSet{
			columns:    cteCols,
			rows:       workingRows,
			collations: collations,
		}

		// Execute the recursive members over the previous iteration's rows
		var newRows [][]interface{}
		for _, rs := range recursives {
			_, more, err := c.selectLocked(rs, args)
			if err != nil {
				return err // as MySQL words it (1690, 3636, ...), no CTE prefix
			}
			newRows = append(newRows, more...)
		}

		if distinct {
			// Keep only rows not seen before; these become the next working set
			// so the recursion converges (UNION semantics).
			fresh := make([][]interface{}, 0, len(newRows))
			for _, row := range newRows {
				key := rowKeyForDedup(row)
				if !seen[key] {
					seen[key] = true
					fresh = append(fresh, row)
				}
			}
			newRows = fresh
		}

		if len(newRows) == 0 {
			completed = true
			break
		}
		if len(allRows)+len(newRows) > maxRecursiveCTERows {
			return fmt.Errorf("recursive CTE row limit exceeded: %d > %d", len(allRows)+len(newRows), maxRecursiveCTERows)
		}

		allRows = append(allRows, newRows...)
		workingRows = newRows
	}
	if !completed {
		return fmt.Errorf("Recursive query aborted after %d iterations. Try increasing @@cte_max_recursion_depth to a larger value.", limit+1) //nolint:staticcheck // MySQL's message (3636)
	}

	if rowCap >= 0 {
		trimmed, err := applySetOpOrderLimit(allRows, cteCols, unionStmt, args, nil)
		if err != nil {
			return err
		}
		allRows = trimmed
	}

	// Store final accumulated results
	c.cteResults[nameLower] = &cteResultSet{
		columns:    cteCols,
		rows:       allRows,
		collations: collations,
	}

	return nil
}

// applySetOpOrderLimit sorts rows by a set operation's ORDER BY (result
// column names or positions) and applies its OFFSET and LIMIT.
func applySetOpOrderLimit(rows [][]interface{}, columns []string, stmt *query.UnionStmt, args []interface{}, folds RowFolds) ([][]interface{}, error) {
	if len(stmt.OrderBy) > 0 {
		idx := make([]int, len(stmt.OrderBy))
		for n, ob := range stmt.OrderBy {
			col := -1
			switch e := ob.Expr.(type) {
			case *query.Identifier:
				for k, name := range columns {
					if strings.EqualFold(name, e.Name) {
						col = k
						break
					}
				}
				if col < 0 {
					return nil, fmt.Errorf("column not found in ORDER BY of set operation: %s", e.Name)
				}
			case *query.NumberLiteral:
				// A number that is no position (1.0, 1e0, -1) is a
				// constant: it ties every row (query.OrdinalPosition).
				pos, ordinal := query.OrdinalPosition(e)
				if !ordinal {
					idx[n] = -1
					continue
				}
				col = pos - 1
				if col < 0 || col >= len(columns) {
					return nil, fmt.Errorf("Unknown column '%s' in 'order clause'", query.OrdinalName(e)) //nolint:staticcheck // MySQL's message (1054)
				}
			default:
				return nil, fmt.Errorf("ORDER BY of a set operation must name a result column or position")
			}
			idx[n] = col
		}
		// Keys folded once per row; indexes sorted, ties by position.
		no := len(stmt.OrderBy)
		keys := make([]interface{}, len(rows)*no)
		for r, row := range rows {
			for n := range stmt.OrderBy {
				if idx[n] < 0 {
					continue
				}
				if v := row[idx[n]]; v != nil {
					keys[r*no+n] = FoldValueForCompare(v, idx[n], folds)
				}
			}
		}
		order := make([]int, len(rows))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(i, j int) int {
			for n, ob := range stmt.OrderBy {
				a, b := keys[i*no+n], keys[j*no+n]
				if a == nil || b == nil {
					if a == nil && b == nil {
						continue
					}
					nullsFirst := !ob.Desc // MySQL: NULLs first ASC, last DESC
					if ob.NullsSpecified {
						nullsFirst = ob.NullsFirst
					}
					if (a == nil) == nullsFirst {
						return -1
					}
					return 1
				}
				if cmp := compareValues(a, b); cmp != 0 {
					if ob.Desc {
						return -cmp
					}
					return cmp
				}
			}
			return i - j
		})
		sortedRows := make([][]interface{}, len(rows))
		for i, j := range order {
			sortedRows[i] = rows[j]
		}
		copy(rows, sortedRows)
	}
	count := func(e query.Expression, what string) (int, error) {
		v, err := EvalExpression(e, args)
		if err != nil {
			return 0, err
		}
		n, ok := toInt(v)
		if !ok || n < 0 {
			return 0, fmt.Errorf("%s must be a non-negative integer", what)
		}
		return n, nil
	}
	if stmt.Offset != nil {
		n, err := count(stmt.Offset, "OFFSET")
		if err != nil {
			return nil, err
		}
		if n >= len(rows) {
			rows = nil
		} else {
			rows = rows[n:]
		}
	}
	if stmt.Limit != nil {
		n, err := count(stmt.Limit, "LIMIT")
		if err != nil {
			return nil, err
		}
		if n < len(rows) {
			rows = rows[:n]
		}
	}
	return rows, nil
}

// ErrSetOpColumnCount is MySQL's 1222: the branches of a UNION, INTERSECT
// or EXCEPT return different numbers of columns.
var ErrSetOpColumnCount = errors.New("The used SELECT statements have a different number of columns") //nolint:staticcheck // MySQL's message (1222)

// executeNestedCTE runs a WITH RECURSIVE query that is a derived table's
// body, FROM (WITH RECURSIVE t AS (...) SELECT ...) x. Its CTE names
// shadow the enclosing statement's CTEs and views of those names (kept as
// views, CTE results or per-query result sets), restored after.
func (c *Catalog) executeNestedCTE(s *query.SelectStmtWithCTE, args []interface{}) ([]string, [][]interface{}, error) {
	saved := map[string]*cteResultSet{}
	hidden := map[string]*query.SelectStmt{}
	var restoreLocal []func()
	for _, cte := range s.CTEs {
		name := toLowerFast(cte.Name)
		if r, ok := c.cteResults[name]; ok {
			saved[name] = r
		}
		if v, ok := c.views[cte.Name]; ok {
			hidden[cte.Name] = v
			delete(c.views, cte.Name)
		}
		restoreLocal = append(restoreLocal, c.hideLocalCTEResult(name))
	}
	defer func() {
		for name, r := range saved {
			c.cteResults[name] = r
		}
		for name, v := range hidden {
			c.views[name] = v
		}
		for _, restore := range restoreLocal {
			restore()
		}
	}()
	return c.executeCTELocked(s, args)
}

// errCTEOrderByOverUnion is MySQL's 1235 for ORDER BY over a recursive
// CTE's UNION.
var errCTEOrderByOverUnion = errors.New("This version of MySQL doesn't yet support 'ORDER BY over UNION in recursive Common Table Expression'") //nolint:staticcheck // MySQL's message (1235)

// errCTERecursiveAggregation is MySQL's 3575.
func errCTERecursiveAggregation(name string) error {
	return fmt.Errorf("Recursive Common Table Expression '%s' can contain neither aggregation nor window functions in recursive query block", name) //nolint:staticcheck // MySQL's message (3575)
}

// recursiveCTEMembers lists the SELECTs of a recursive CTE's UNION in
// order; distinct is true when one of its UNIONs is not UNION ALL. ok is
// false for other set operations.
func recursiveCTEMembers(u *query.UnionStmt) (members []*query.SelectStmt, distinct, ok bool) {
	var walk func(st query.Statement) bool
	walk = func(st query.Statement) bool {
		switch x := st.(type) {
		case *query.SelectStmt:
			members = append(members, x)
			return true
		case *query.UnionStmt:
			if x.Op != query.SetOpUnion {
				return false
			}
			if !x.All {
				distinct = true
			}
			return walk(x.Left) && walk(x.Right)
		}
		return false
	}
	ok = walk(u)
	return members, distinct, ok
}

// selectReadsTable reports whether sel reads the table (or CTE) name.
func selectReadsTable(sel *query.SelectStmt, nameLower string) bool {
	for _, t := range query.TablesReadBy(sel) {
		if strings.EqualFold(t, nameLower) {
			return true
		}
	}
	return false
}

// recursiveTableReadOnce reports a recursive member that names the CTE
// once in its FROM clause and nowhere else (MySQL's 3577 otherwise: a
// second reference, a derived table or another subquery reading it).
func recursiveTableReadOnce(sel *query.SelectStmt, nameLower string) bool {
	direct := 0
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, r := range refs {
		if r == nil {
			continue
		}
		switch {
		case r.Subquery != nil:
			if selectReadsTable(r.Subquery, nameLower) {
				return false
			}
		case r.SubqueryStmt != nil:
			for _, t := range query.TablesReadBy(r.SubqueryStmt) {
				if strings.EqualFold(t, nameLower) {
					return false
				}
			}
		case r.JoinGroup != nil:
			if selectReadsTable(r.JoinGroup, nameLower) {
				return false
			}
		case strings.EqualFold(r.Name, nameLower):
			direct++
		}
	}
	// Expressions: the statement without its FROM clause reads the CTE
	// only through subqueries.
	rest := *sel
	rest.From, rest.Joins = nil, nil
	return direct == 1 && !selectReadsTable(&rest, nameLower)
}

// selectAggregatesOrWindows reports a SELECT that aggregates or has a
// window function in its select list or HAVING.
func selectAggregatesOrWindows(sel *query.SelectStmt) bool {
	if len(sel.GroupBy) > 0 || exprHasAggregate(sel.Having) {
		return true
	}
	for _, col := range sel.Columns {
		if exprHasAggregate(col) || exprHasWindow(col) {
			return true
		}
	}
	return false
}

// exprHasWindow reports a window function in e.
func exprHasWindow(e query.Expression) bool {
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			if _, ok := v.Interface().(*query.WindowExpr); ok {
				found = true
				return
			}
			if _, ok := v.Interface().(*query.SelectStmt); ok {
				return // a subquery's windows are its own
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
	return found
}

// setOpCount evaluates a set operation's LIMIT or OFFSET.
func setOpCount(e query.Expression, args []interface{}, what string) (int, error) {
	v, err := EvalExpression(e, args)
	if err != nil {
		return 0, err
	}
	n, ok := toInt(v)
	if !ok || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", what)
	}
	return n, nil
}
