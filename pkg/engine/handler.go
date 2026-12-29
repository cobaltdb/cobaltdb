package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// tableHandler is a session's open HANDLER: a cursor over a table's rows
// in the order of an index (or the primary key: table order).
type tableHandler struct {
	table string // the table opened
	alias string // the handler's name
	// index is the order the cursor last read in ("" table order); pos
	// the order columns' values of the row last read; state where the
	// cursor is: handlerUnset, handlerAtRow, handlerPastEnd or
	// handlerBeforeStart.
	index string
	pos   []interface{}
	state int
	// read counts the rows table order has read, for a table without a
	// primary key (whose rows have no key to continue from).
	read int64
}

const (
	handlerUnset = iota
	handlerAtRow
	handlerPastEnd
	handlerBeforeStart
)

func unknownHandler(name string) error {
	return fmt.Errorf("Unknown table '%s' in HANDLER", name) //nolint:staticcheck // MySQL's message (1109)
}

// executeHandler runs HANDLER OPEN/CLOSE, and READ (whose rows Query
// returns).
func (db *DB) executeHandler(ctx context.Context, s *query.HandlerStmt, args []interface{}) (*Rows, error) {
	sess := sessionFrom(ctx)
	if sess == nil {
		return nil, errors.New("HANDLER needs a session")
	}
	key := strings.ToLower(s.Table)
	switch s.Op {
	case "OPEN":
		name := s.Table
		if s.Alias != "" {
			name = s.Alias
		}
		sess.mu.Lock()
		_, open := sess.handlers[strings.ToLower(name)]
		sess.mu.Unlock()
		if open {
			return nil, fmt.Errorf("Not unique table/alias: '%s'", name) //nolint:staticcheck // MySQL's message (1066)
		}
		if _, err := db.catalog.GetTable(s.Table); err != nil {
			if _, verr := db.catalog.GetView(s.Table); verr == nil {
				return nil, fmt.Errorf("'%s.%s' is not BASE TABLE", schemaName(ctx), s.Table) //nolint:staticcheck // MySQL's message (1347)
			}
			return nil, fmt.Errorf("Table '%s.%s' doesn't exist", schemaName(ctx), s.Table) //nolint:staticcheck // MySQL's message (1146)
		}
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.handlers == nil {
			sess.handlers = make(map[string]*tableHandler)
		}
		sess.handlers[strings.ToLower(name)] = &tableHandler{table: s.Table, alias: name}
		return nil, nil
	case "CLOSE":
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if _, open := sess.handlers[key]; !open {
			return nil, unknownHandler(s.Table)
		}
		delete(sess.handlers, key)
		return nil, nil
	}
	sess.mu.Lock()
	h := sess.handlers[key]
	sess.mu.Unlock()
	if h == nil {
		return nil, unknownHandler(s.Table)
	}
	return db.readHandler(ctx, sess, h, s, args)
}

// handlerOrder is the columns a read orders by: the index's, then the
// primary key's (InnoDB's secondary index entries end with it).
func (db *DB) handlerOrder(h *tableHandler, index string) ([]string, int, error) {
	t, err := db.catalog.GetTable(h.table)
	if err != nil {
		return nil, 0, err
	}
	var cols []string
	switch {
	case index == "":
		cols = append(cols, t.PrimaryKey...)
	case strings.EqualFold(index, "PRIMARY"):
		if len(t.PrimaryKey) == 0 {
			return nil, 0, fmt.Errorf("Key '%s' doesn't exist in table '%s'", index, h.alias) //nolint:staticcheck // MySQL's message (1176)
		}
		cols = append(cols, t.PrimaryKey...)
	default:
		found := false
		for _, idx := range db.catalog.GetTableIndexes(h.table) {
			if !idx.Hidden && strings.EqualFold(idx.DisplayName(), index) {
				cols, found = append(cols, idx.Columns...), true
				break
			}
		}
		if !found {
			return nil, 0, fmt.Errorf("Key '%s' doesn't exist in table '%s'", index, h.alias) //nolint:staticcheck // MySQL's message (1176)
		}
	}
	parts := len(cols)
	for _, pk := range t.PrimaryKey {
		dup := false
		for _, c := range cols {
			dup = dup || strings.EqualFold(c, pk)
		}
		if !dup {
			cols = append(cols, pk)
		}
	}
	return cols, parts, nil
}

// readHandler runs HANDLER ... READ as a SELECT of the rows after (or
// before) the cursor in the index's order, and moves the cursor to the
// last row returned. NULL sorts first, as in the index.
func (db *DB) readHandler(ctx context.Context, sess *Session, h *tableHandler, s *query.HandlerStmt, args []interface{}) (*Rows, error) {
	if _, err := db.catalog.GetTable(h.table); err != nil {
		sess.mu.Lock()
		delete(sess.handlers, strings.ToLower(h.alias)) // dropped: MySQL closes it
		sess.mu.Unlock()
		return nil, unknownHandler(s.Table)
	}
	cols, parts, err := db.handlerOrder(h, s.Index)
	if err != nil {
		return nil, err
	}
	if len(s.Values) > parts {
		return nil, fmt.Errorf("Too many key parts specified; max %d parts allowed", parts) //nolint:staticcheck // MySQL's message (1070)
	}
	var values []interface{}
	if len(s.Values) > 0 {
		vrows, err := db.query(handlerContext(ctx), "", &query.SelectStmt{Columns: s.Values}, args)
		if err != nil {
			return nil, err
		}
		if len(vrows.rows) == 1 {
			values = vrows.rows[0]
		}
		_ = vrows.Close()
	}
	var params []interface{}
	param := func(v interface{}) query.Expression {
		params = append(params, v)
		return &query.PlaceholderExpr{Index: len(args) + len(params) - 1}
	}
	col := func(i int) query.Expression { return &query.Identifier{Name: cols[i]} }
	// after/before: the rows past vals (the first len(vals) order
	// columns) in the index order; orEqual takes the equal ones too.
	compare := func(vals []interface{}, forward, orEqual bool) query.Expression {
		var cond query.Expression
		var eqs query.Expression
		for i, v := range vals {
			var past query.Expression
			switch {
			case forward && v == nil:
				past = &query.IsNullExpr{Expr: col(i), Not: true}
			case forward:
				past = &query.BinaryExpr{Left: col(i), Operator: query.TokenGt, Right: param(v)}
			case v == nil:
				past = &query.BooleanLiteral{Value: false}
			default:
				past = &query.BinaryExpr{Left: &query.BinaryExpr{Left: col(i), Operator: query.TokenLt, Right: param(v)},
					Operator: query.TokenOr, Right: &query.IsNullExpr{Expr: col(i)}}
			}
			cond = orExpr(cond, handlerAnd(eqs, past))
			eqs = handlerAnd(eqs, &query.BinaryExpr{Left: col(i), Operator: query.TokenNullSafeEq, Right: param(v)})
		}
		if orEqual {
			cond = orExpr(cond, eqs)
		}
		return cond
	}
	forward, onlyEqual := true, false
	var where query.Expression
	moved := s.Index != h.index || h.state == handlerUnset
	empty := false
	switch s.Mode {
	case "FIRST":
	case "LAST":
		forward = false
	case "NEXT":
		switch {
		case moved || h.state == handlerBeforeStart:
		case h.state == handlerPastEnd:
			empty = true
		default:
			where = compare(h.pos, true, false)
		}
	case "PREV":
		forward = false
		switch {
		case moved || h.state == handlerPastEnd:
		case h.state == handlerBeforeStart:
			empty = true
		default:
			where = compare(h.pos, false, false)
		}
	case "=":
		onlyEqual = true
		for i, v := range values {
			where = handlerAnd(where, &query.BinaryExpr{Left: col(i), Operator: query.TokenNullSafeEq, Right: param(v)})
		}
	case ">=", ">":
		where = compare(values, true, s.Mode == ">=")
	case "<=", "<":
		forward = false
		where = compare(values, false, s.Mode == "<=")
	}
	keyless := len(cols) == 0 || (s.Index == "" && parts == 0)
	if keyless && s.Index == "" && s.Mode == "NEXT" && !moved && h.state == handlerAtRow {
		where = nil // a keyless table continues by count
	}
	sel := &query.SelectStmt{
		Columns: []query.Expression{&query.StarExpr{}},
		From:    &query.TableRef{Name: h.table},
		Where:   handlerAnd(where, s.Where),
	}
	if empty {
		sel.Where = &query.BooleanLiteral{Value: false}
	}
	for i := range cols {
		sel.OrderBy = append(sel.OrderBy, &query.OrderByExpr{Expr: col(i), Desc: !forward})
	}
	limit := int64(1)
	sel.Limit = &query.NumberLiteral{Value: 1, Raw: "1"}
	if s.Limit != nil {
		sel.Limit = s.Limit
		if n, ok := s.Limit.(*query.NumberLiteral); ok {
			limit = int64(n.Value)
		} else {
			limit = -1
		}
	}
	sel.Offset = s.Offset
	if keyless && s.Index == "" && s.Mode == "NEXT" && !moved && h.state == handlerAtRow {
		sel.Offset = &query.NumberLiteral{Value: float64(h.read), Raw: fmt.Sprint(h.read)}
		if s.Offset != nil {
			sel.Offset = &query.BinaryExpr{Left: sel.Offset, Operator: query.TokenPlus, Right: s.Offset}
		}
	}
	rows, err := db.query(handlerContext(ctx), "", sel, append(append([]interface{}(nil), args...), params...))
	if err != nil {
		return nil, err
	}
	h.index = s.Index
	n := int64(len(rows.rows))
	if n > 0 {
		last := rows.rows[n-1]
		h.pos = h.pos[:0]
		for _, c := range cols {
			for j, name := range rows.columns {
				if strings.EqualFold(name, c) {
					h.pos = append(h.pos, last[j])
					break
				}
			}
		}
		h.state = handlerAtRow
		if s.Mode == "FIRST" || moved && s.Mode == "NEXT" {
			h.read = 0
		}
		h.read += n
	}
	if !onlyEqual && (n == 0 || limit >= 0 && n < limit) {
		h.state = handlerPastEnd
		if !forward {
			h.state = handlerBeforeStart
		}
	}
	return rows, nil
}

// handlerContext keeps a HANDLER's internal SELECT from streaming: the
// cursor needs its last row.
func handlerContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, rowStreamerKey{}, &rowStreamerSlot{claimed: true})
}

func handlerAnd(a, b query.Expression) query.Expression {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

func orExpr(a, b query.Expression) query.Expression {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenOr, Right: b}
}
