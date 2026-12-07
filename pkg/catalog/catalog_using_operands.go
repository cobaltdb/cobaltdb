package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A USING or NATURAL join matches its names against the columns of its two
// operands as they stand at that join. The joined columns are coalesced
// (https://dev.mysql.com/doc/refman/8.4/en/join.html), so an earlier
// USING/NATURAL merge gives its operand one column of the name, while
// tables an ON, CROSS or STRAIGHT join put side by side keep one each. MySQL
// (mark_common_columns, sql_base.cc) walks the left operand's columns in
// the join's column order; a column whose name is joined is ambiguous when
// the right operand has the name twice or an earlier left column of the
// name was already matched: 1052 "Column 'c' in from clause is ambiguous",
// naming the left column as declared. A joined name missing from either
// operand is reported (1054) only after that walk. Joins are bound left to
// right, a comma starts a new operand (JOIN binds tighter), and a RIGHT
// join walks its right operand. The check runs when the statement is
// bound: before any row is read, so empty tables, WHERE 1=0, LIMIT 0 and
// COM_STMT_PREPARE's probe fail too.

// usingOperandColumn is one column of a join operand: its name as declared
// and lower-cased.
type usingOperandColumn struct {
	name, lower string
}

// fromOperandAmbiguity returns MySQL's 1052 for the first USING or NATURAL
// join of q's FROM clause (parenthesized joins and derived tables' bodies,
// which MySQL binds first, included) that meets an operand with a joined
// name twice. It reads definitions only (staticSourceColumns) and gives up
// silently, leaving the statement to the existing checks, at a source it
// cannot resolve that way or at a joined name an operand lacks.
func (c *Catalog) fromOperandAmbiguity(q *query.SelectStmt) error {
	return c.fromOperandAmbiguityDepth(q, 0)
}

func (c *Catalog) fromOperandAmbiguityDepth(q *query.SelectStmt, depth int) error {
	if q == nil || q.From == nil || depth > 16 || !fromHasMergingJoin(q, depth) {
		return nil
	}
	// Derived tables are bound before the FROM clause holding them.
	var derived func(ref *query.TableRef) error
	derived = func(ref *query.TableRef) error {
		switch {
		case ref == nil:
		case ref.JoinGroup != nil:
			for _, r := range fromRefs(ref.JoinGroup) {
				if err := derived(r); err != nil {
					return err
				}
			}
		case ref.Subquery != nil:
			return c.fromOperandAmbiguityDepth(ref.Subquery, depth+1)
		}
		return nil
	}
	refs := fromRefs(q)
	for _, ref := range refs {
		if err := derived(ref); err != nil {
			return err
		}
	}
	// A derived table's body is bound before the FROM clause holding it:
	// an unknown column there (checkSingleTableColumnRefs) is its error,
	// which the existing path reports.
	for _, ref := range refs {
		if ref != nil && ref.Subquery != nil && c.checkSingleTableColumnRefs(ref.Subquery) != nil {
			return nil
		}
	}
	_, _, err := c.joinChainColumns(q.From, q.Joins, depth)
	return err
}

// fromRefs returns q's FROM and JOIN sources.
func fromRefs(q *query.SelectStmt) []*query.TableRef {
	refs := []*query.TableRef{q.From}
	for _, j := range q.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	return refs
}

// fromHasMergingJoin reports whether q's FROM clause has a USING or NATURAL
// join, in a parenthesized join or a derived table's body too.
func fromHasMergingJoin(q *query.SelectStmt, depth int) bool {
	if q == nil || depth > 16 {
		return false
	}
	for _, j := range q.Joins {
		if j != nil && j.Condition == nil && (len(j.Using) > 0 || j.Natural) {
			return true
		}
	}
	for _, ref := range fromRefs(q) {
		if ref == nil {
			continue
		}
		if fromHasMergingJoin(ref.JoinGroup, depth+1) || fromHasMergingJoin(ref.Subquery, depth+1) {
			return true
		}
	}
	return false
}

// joinChainColumns returns the columns of the join of from and joins in
// MySQL's order, or the first operand ambiguity. ok is false when a source
// or a joined name could not be resolved; the caller then stops checking.
func (c *Catalog) joinChainColumns(from *query.TableRef, joins []*query.JoinClause, depth int) (cols []usingOperandColumn, ok bool, err error) {
	if depth > 16 {
		return nil, false, nil
	}
	left, ok, err := c.joinOperandColumns(from, depth)
	if !ok || err != nil {
		return nil, ok, err
	}
	// done holds the columns of the comma operands before the current one.
	var done []usingOperandColumn
	for _, j := range joins {
		if j == nil {
			return nil, false, nil
		}
		right, ok, err := c.joinOperandColumns(j.Table, depth)
		if !ok || err != nil {
			return nil, ok, err
		}
		switch {
		case j.Comma:
			done = append(done, left...)
			left = right
		case j.Condition == nil && (len(j.Using) > 0 || j.Natural):
			left, ok, err = mergeJoinOperands(left, right, j)
			if !ok || err != nil {
				return nil, ok, err
			}
		default:
			left = append(append([]usingOperandColumn(nil), left...), right...)
		}
	}
	return append(done, left...), true, nil
}

// joinOperandColumns returns a FROM source's columns. A parenthesized join
// is checked as a chain of its own.
func (c *Catalog) joinOperandColumns(ref *query.TableRef, depth int) ([]usingOperandColumn, bool, error) {
	if ref == nil {
		return nil, false, nil
	}
	if ref.JoinGroup != nil {
		if ref.JoinGroup.From == nil {
			return nil, false, nil
		}
		return c.joinChainColumns(ref.JoinGroup.From, ref.JoinGroup.Joins, depth+1)
	}
	names, ok := c.staticSourceColumns(ref)
	if !ok {
		return nil, false, nil
	}
	cols := make([]usingOperandColumn, len(names))
	for i, n := range names {
		cols[i] = usingOperandColumn{name: n, lower: toLowerFast(n)}
	}
	return cols, true, nil
}

// mergeJoinOperands applies MySQL's matching of a USING or NATURAL join to
// its operands and returns the join's columns: the coalesced ones first,
// in the walked operand's order, then that operand's other columns, then
// the other operand's.
func mergeJoinOperands(left, right []usingOperandColumn, j *query.JoinClause) ([]usingOperandColumn, bool, error) {
	outer, inner := left, right
	if j.Type == query.TokenRight {
		outer, inner = right, left
	}
	innerCount := make(map[string]int, len(inner))
	for _, col := range inner {
		innerCount[col.lower]++
	}
	joined := map[string]bool{}
	if len(j.Using) > 0 {
		for _, u := range j.Using {
			joined[toLowerFast(u)] = true
		}
	} else {
		for _, col := range outer {
			if innerCount[col.lower] > 0 {
				joined[col.lower] = true
			}
		}
	}
	matched := map[string]bool{}
	for _, col := range outer {
		if !joined[col.lower] || innerCount[col.lower] == 0 {
			continue
		}
		if innerCount[col.lower] > 1 || matched[col.lower] {
			return nil, false, fmt.Errorf("Column '%s' in from clause is ambiguous", col.name) //nolint:staticcheck // MySQL's message (1052), as catalog_join_group.go words it
		}
		matched[col.lower] = true
	}
	for name := range joined {
		if !matched[name] {
			return nil, false, nil // a joined name an operand lacks: 1054, reported elsewhere
		}
	}
	cols := make([]usingOperandColumn, 0, len(outer)+len(inner))
	for _, col := range outer {
		if matched[col.lower] {
			cols = append(cols, col)
		}
	}
	for _, col := range outer {
		if !matched[col.lower] {
			cols = append(cols, col)
		}
	}
	for _, col := range inner {
		if !matched[col.lower] {
			cols = append(cols, col)
		}
	}
	return cols, true, nil
}

// noteNestedFromAmbiguity notes in b the operand ambiguity of every query
// nested in q's clauses (at any depth), at the query's place: MySQL binds a
// nested query where it stands, its FROM clause before its own clauses.
func (c *Catalog) noteNestedFromAmbiguity(q *query.SelectStmt, b *bindErrors) {
	c.noteNestedFromAmbiguityUnder(q, nil, b)
}

// noteNestedFromAmbiguityUnder is noteNestedFromAmbiguity for the queries
// nested in q, whose outermost enclosing query in the statement's own
// clauses is top (nil: q is the statement).
func (c *Catalog) noteNestedFromAmbiguityUnder(q, top *query.SelectStmt, b *bindErrors) {
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				outer := top
				if outer == nil {
					outer = nested
				}
				if err := c.fromOperandAmbiguity(nested); err != nil && b.noteQuery(nested, err) {
					b.fromQuery = outer
				}
				c.noteNestedFromAmbiguityUnder(nested, outer, b)
			}
		}
	}
}

// bindScope is what one query level offers its column references, from
// definitions alone: its sources' columns, its sources by qualifier and its
// SELECT aliases. known is false when a source could not be resolved that
// way, so no reference that could reach the level is called unknown.
type bindScope struct {
	known      bool
	columns    map[string]bool
	qualifiers map[string]map[string]bool
	aliases    map[string]bool
}

func (c *Catalog) staticBindScope(q *query.SelectStmt) bindScope {
	sc := bindScope{known: true, columns: map[string]bool{}, qualifiers: map[string]map[string]bool{}, aliases: map[string]bool{}}
	for _, col := range q.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			sc.aliases[toLowerFast(ae.Alias)] = true
		}
	}
	if q.From == nil {
		return sc
	}
	for _, ref := range fromRefs(q) {
		names, ok := c.staticSourceColumns(ref)
		if !ok {
			return bindScope{}
		}
		cols := make(map[string]bool, len(names))
		for _, n := range names {
			cols[toLowerFast(n)] = true
			sc.columns[toLowerFast(n)] = true
		}
		// A table with an alias is named by its alias only, as in MySQL
		// (`ta.x` over `FROM ta p` is unknown, #54); without one, by its name.
		qual := ref.Alias
		if qual == "" {
			qual = ref.Name
		}
		if qual != "" {
			qual = toLowerFast(qual)
			if prev, dup := sc.qualifiers[qual]; dup {
				for k := range prev {
					cols[k] = true
				}
			}
			sc.qualifiers[qual] = cols
		}
	}
	return sc
}

// unknownReference reports whether the column reference ref certainly names
// no column of the levels in scope (innermost last), and its text.
func unknownReference(ref query.Expression, scope []bindScope) (string, bool) {
	for _, sc := range scope {
		if !sc.known {
			return "", false
		}
	}
	var qual, name, text string
	switch x := ref.(type) {
	case *query.Identifier:
		text = x.Name
		if strings.HasPrefix(x.Name, "@") || x.Name == "*" || strings.HasSuffix(x.Name, ".*") {
			return "", false
		}
		if strings.Count(x.Name, ".") > 1 {
			return "", false
		}
		if i := strings.IndexByte(x.Name, '.'); i >= 0 {
			qual, name = x.Name[:i], x.Name[i+1:]
		} else {
			name = x.Name
		}
	case *query.QualifiedIdentifier:
		if x.Column == "*" || strings.Contains(x.Table, ".") {
			return "", false
		}
		qual, name, text = x.Table, x.Column, x.Table+"."+x.Column
	default:
		return "", false
	}
	if name == "" {
		return "", false
	}
	lname := toLowerFast(name)
	if qual == "" {
		for _, sc := range scope {
			if sc.columns[lname] || sc.aliases[lname] {
				return "", false
			}
		}
		return text, true
	}
	// A qualified name passes a nearer source of its qualifier that lacks
	// the column and reads an enclosing one's (#47): it is unknown only
	// when no source of the qualifier in scope has the column.
	lqual := toLowerFast(qual)
	for i := len(scope) - 1; i >= 0; i-- {
		if cols, ok := scope[i].qualifiers[lqual]; ok && cols[lname] {
			return "", false
		}
	}
	return text, true
}

// unknownColumnBefore returns MySQL's 1054 for the first column reference
// of stmt (nested queries included, each read in the scope of the levels
// around it) that certainly names no column and that MySQL binds before
// b's error, a nested query's FROM ambiguity or a window specification's
// error: the reference's error is raised first.
func (c *Catalog) unknownColumnBefore(stmt *query.SelectStmt, b *bindErrors) error {
	best, bestSeq := error(nil), b.seq
	var visit func(q *query.SelectStmt, scope []bindScope)
	visit = func(q *query.SelectStmt, scope []bindScope) {
		if len(scope) > 16 {
			return
		}
		scope = append(scope[:len(scope):len(scope)], c.staticBindScope(q))
		windowClauses := windowSpecClauses(q)
		for i, exprs := range queryClauseExprs(q) {
			for _, e := range exprs {
				walkColumnRefs(e, func(ref query.Expression) {
					seq := b.refSeq(ref)
					if seq >= bestSeq {
						return
					}
					if text, unknown := unknownReference(ref, scope); unknown {
						clause := outerResolutionClauses[i]
						if wc, ok := windowClauses[ref]; ok {
							clause = wc
						}
						best, bestSeq = fmt.Errorf("Unknown column '%s' in '%s'", text, clause), seq //nolint:staticcheck // MySQL's message (1054)
					}
				})
				for _, nested := range nestedQueriesOf(e) {
					visit(nested, scope)
				}
			}
		}
	}
	visit(stmt, nil)
	return best
}
