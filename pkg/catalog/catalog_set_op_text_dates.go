package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL types a set operation's columns over all of its branches at
// once: `SELECT dt ... UNION ALL SELECT ts ... UNION SELECT c ...` of a
// DATE, a DATETIME and a CHAR column is a VARCHAR column, so the DATE
// values keep their text ('2023-05-05') and do not meet the DATETIME
// ones as one row. The engine combines two sides at a time, and the
// inner UNION ALL widened the DATE values to '2023-05-05 00:00:00' before
// the CHAR branch made the column text. A column some branch makes a
// string by its definition (setOpStaticText over the whole operation) is
// therefore not widened at any of its nodes (setOpTreeColumns.noWiden).

// setOpTreeColumns are the columns of a whole set operation tree that
// are no temporal type (noWiden: a string or number branch) and those
// that are strings (str: a string branch, or a number branch beside a
// temporal one), as MySQL types the columns over every branch: their
// numbers are stored as text at every node, each with its own branch's
// digits (123456 UNION 2.5 UNION tm keeps '123456', not the DECIMAL
// node's '123456.0').
type setOpTreeColumns struct {
	noWiden, str []bool
}

// setOpTreeColumnsOf computes stmt's setOpTreeColumns, one entry per
// column of its widest branch.
func (c *Catalog) setOpTreeColumnsOf(stmt *query.UnionStmt) setOpTreeColumns {
	n := 0
	for _, b := range statementBlocks(stmt, 0) {
		n = max(max(n, len(b.Columns)), len(c.resultCollations(b)))
	}
	if n == 0 {
		return setOpTreeColumns{}
	}
	static := c.setOpStaticText(stmt, n)
	number := make([]bool, n)
	temporal := make([]bool, n)
	var scan func(s query.Statement, depth int)
	scan = func(s query.Statement, depth int) {
		for _, b := range statementBlocks(s, depth) {
			if inner := parenthesizedQueryOf(b); inner != nil && depth < 32 {
				scan(inner, depth+1)
				continue
			}
			for i := 0; i < n && i < len(b.Columns); i++ {
				if c.numberItem(b, b.Columns[i]) {
					number[i] = true
				}
			}
			for i, t := range c.selectTemporalTypes(b, depth+1) {
				switch t.kind {
				case "DATE", "DATETIME", "TIME":
					if i < n {
						temporal[i] = true
					}
				}
			}
		}
	}
	scan(stmt, 0)
	var out setOpTreeColumns
	for i := 0; i < n; i++ {
		if static[i] || number[i] {
			if out.noWiden == nil {
				out.noWiden = make([]bool, n)
			}
			out.noWiden[i] = true
		}
		if static[i] || number[i] && temporal[i] {
			if out.str == nil {
				out.str = make([]bool, n)
			}
			out.str[i] = true
		}
	}
	return out
}

// SetOpTreeColumns is setOpTreeColumnsOf for the engine's set operations.
func (c *Catalog) SetOpTreeColumns(stmt *query.UnionStmt) (noWiden, str []bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t := c.setOpTreeColumnsOf(stmt)
	return t.noWiden, t.str
}

// noteSetOpRoot records, in the call's subquery cache, the text columns
// of stmt's tree for each set operation inside it (setOpDateWidening
// reads them), unless stmt is itself inside a recorded tree.
func (c *Catalog) noteSetOpRoot(stmt *query.UnionStmt) {
	v, ok := c.subqueryCaches.Load(goroutineID())
	if !ok {
		return
	}
	sc := v.(*subqueryCache)
	sc.mu.Lock()
	_, inner := sc.setOpText[stmt]
	sc.mu.Unlock()
	if inner {
		return
	}
	tree := c.setOpTreeColumnsOf(stmt)
	var nodes []*query.UnionStmt
	var walk func(s query.Statement, depth int)
	walk = func(s query.Statement, depth int) {
		if depth > 64 {
			return
		}
		switch x := s.(type) {
		case *query.UnionStmt:
			nodes = append(nodes, x)
			walk(x.Left, depth+1)
			walk(x.Right, depth+1)
		case *query.SelectStmt:
			if q := parenthesizedQueryOf(x); q != nil {
				walk(q, depth+1) // (SELECT ... UNION SELECT ...) UNION ...
			}
		}
	}
	walk(stmt, 0)
	sc.mu.Lock()
	if sc.setOpText == nil {
		sc.setOpText = map[*query.UnionStmt]setOpTreeColumns{}
	}
	for _, n := range nodes {
		sc.setOpText[n] = tree
	}
	sc.mu.Unlock()
}

// setOpTextOf is the tree columns noteSetOpRoot recorded for stmt.
func (c *Catalog) setOpTextOf(stmt *query.UnionStmt) setOpTreeColumns {
	v, ok := c.subqueryCaches.Load(goroutineID())
	if !ok {
		return setOpTreeColumns{}
	}
	sc := v.(*subqueryCache)
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.setOpText[stmt]
}

// numberItem reports a select item of s that is a number by its
// definition: a number literal, a numeric column of a base table or
// arithmetic of them.
func (c *Catalog) numberItem(s *query.SelectStmt, item query.Expression) bool {
	switch x := unaliased(item).(type) {
	case *query.NumberLiteral:
		return true
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent:
			return c.numberItem(s, x.Left) && c.numberItem(s, x.Right)
		}
		return false
	}
	t, ok := c.baseColumnItemType(s, item)
	if !ok {
		return false
	}
	t = strings.ToUpper(t)
	for _, p := range []string{"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT", "DECIMAL", "NUMERIC", "DEC", "FIXED", "FLOAT", "DOUBLE", "REAL"} {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}
