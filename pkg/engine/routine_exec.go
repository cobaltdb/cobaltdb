package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Stored program execution. A procedure body runs statement by statement
// in a routineExec: compound statements (DECLARE, SET of a local
// variable, IF, CASE, WHILE, REPEAT, LOOP, LEAVE, ITERATE, nested
// blocks, cursors, handlers, SELECT ... INTO) are interpreted here; other
// statements run through DB.execute/DB.query with the parameters and
// variables in scope substituted as literals (substituteParamsInStatement).
// Expressions (conditions, SET values, DEFAULT) are evaluated as a SELECT
// of the expression, so they may hold subqueries.

// maxRoutineLoopIterations bounds one loop statement, so a loop whose exit
// condition never holds fails instead of running forever.
const maxRoutineLoopIterations = 10_000_000

type routineVar struct {
	value interface{}
	typ   string // declared type, "" for parameters
}

type routineScope struct {
	vars     map[string]*routineVar // lower-case name
	cursors  map[string]*routineCursor
	handlers []*query.DeclareHandlerStmt
}

type routineCursor struct {
	query query.Statement
	rows  [][]interface{}
	pos   int
	open  bool
	width int // the result's column count, set at OPEN
}

type routineExec struct {
	db      *DB
	ctx     context.Context
	scopes  []*routineScope
	capture bool
	rows    *Rows // last result set (CALL from a query)
	// affected sums the rows the body's statements changed.
	affected int64
	// userVars is the store a body's user variable assignments use (the
	// session's; a per-run one without a session).
	userVars query.UserVariables
	// handling holds the conditions that activated the handlers now
	// running, innermost last (GET DIAGNOSTICS reads it); running the
	// blocks that declared them.
	handling []diagCondition
	running  []*routineScope
}

// bind binds the body's deferred user variables (SELECT @n := ... in a
// stored program) to the caller's store and substitutes the variables in
// scope.
func (r *routineExec) bind(stmt query.Statement) query.Statement {
	if r.userVars == nil {
		if sess := sessionFrom(r.ctx); sess != nil {
			r.userVars = sess
		} else {
			r.userVars = &query.LocalUserVariables{}
		}
	}
	return substituteParamsInStatement(query.BindUserVariables(stmt, r.userVars), r.values())
}

// Control flow, carried as errors through the statement lists.
type routineLeave struct{ label string }

func (e *routineLeave) Error() string { return "LEAVE " + e.label + " outside its block" }

type routineIterate struct{ label string }

func (e *routineIterate) Error() string { return "ITERATE " + e.label + " outside its loop" }

type routineReturn struct{ value interface{} }

func (e *routineReturn) Error() string { return "RETURN outside a function" }

// errRoutineNotFound is MySQL's NOT FOUND condition (1329).
var errRoutineNotFound = errors.New("No data - zero rows fetched, selected, or processed") //nolint:staticcheck // MySQL's message

func (r *routineExec) lookup(name string) *routineVar {
	lower := strings.ToLower(name)
	for i := len(r.scopes) - 1; i >= 0; i-- {
		if v, ok := r.scopes[i].vars[lower]; ok {
			return v
		}
	}
	return nil
}

// values flattens the variables in scope, inner ones winning.
func (r *routineExec) values() map[string]interface{} {
	out := make(map[string]interface{})
	for _, s := range r.scopes {
		for k, v := range s.vars {
			out[k] = v.value
			if scale, ok := decimalTypeScale(v.typ); ok && v.value != nil {
				switch v.value.(type) {
				case float64, int64, int:
					out[k] = catalog.RoutineDecimal{Value: v.value, Scale: scale}
				}
			}
			if cast := catalog.RoutineCastType(v.typ); cast != "" && v.value != nil {
				out[k] = catalog.RoutineTyped{Value: v.value, Cast: cast}
			}
		}
	}
	return out
}

// decimalTypeScale is the scale of a DECIMAL(p,s) declared type.
func decimalTypeScale(typ string) (int, bool) {
	upper := strings.ToUpper(strings.TrimSpace(typ))
	if base := hintBase(upper); base != "DECIMAL" && base != "NUMERIC" && base != "DEC" && base != "FIXED" {
		return 0, false
	}
	open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
	if open < 0 || end <= open {
		return 0, true // DECIMAL is DECIMAL(10,0)
	}
	parts := strings.Split(upper[open+1:end], ",")
	if len(parts) < 2 {
		return 0, true
	}
	n, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || n < 0 || n > 30 {
		return 0, false
	}
	return n, true
}

func (r *routineExec) cursor(name string) (*routineCursor, error) {
	lower := strings.ToLower(name)
	for i := len(r.scopes) - 1; i >= 0; i-- {
		if c, ok := r.scopes[i].cursors[lower]; ok {
			return c, nil
		}
	}
	return nil, fmt.Errorf("Undeclared cursor: %s", name) //nolint:staticcheck // MySQL's message (1324)
}

// assign sets a variable in scope, fitted to its declared type.
func (r *routineExec) assign(name string, value interface{}) error {
	if strings.HasPrefix(name, "@") && !strings.HasPrefix(name, "@@") {
		if sess := sessionFrom(r.ctx); sess != nil {
			sess.SetUserVariable(name[1:], value)
		}
		return nil
	}
	v := r.lookup(name)
	if v == nil {
		return fmt.Errorf("Undeclared variable: %s", name) //nolint:staticcheck // MySQL's message (1327)
	}
	fitted, err := fitRoutineValue(value, v.typ, name)
	if err != nil {
		return err
	}
	v.value = fitted
	return nil
}

// fitRoutineValue converts value to a declared variable type, as a column
// of that type would store it.
func fitRoutineValue(value interface{}, typ, name string) (interface{}, error) {
	if typ == "" || value == nil {
		return value, nil
	}
	return catalog.FitToDeclaredType(value, typ, name)
}

// eval evaluates an expression with the variables in scope.
func (r *routineExec) eval(e query.Expression) (interface{}, error) {
	if e == nil {
		return nil, nil
	}
	sel := &query.SelectStmt{Columns: []query.Expression{e}}
	stmt := r.bind(sel)
	rows, err := r.db.query(r.ctx, "", stmt, nil)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if len(rows.rows) == 0 || len(rows.rows[0]) == 0 {
		return nil, nil
	}
	return rows.rows[0][0], nil
}

func (r *routineExec) cond(e query.Expression) (bool, error) {
	v, err := r.eval(e)
	if err != nil {
		return false, err
	}
	return catalog.Truthy(v), nil
}

// runBlock runs a statement list as a block with its own scope.
func (r *routineExec) runBlock(body []query.Statement, label string) error {
	r.scopes = append(r.scopes, &routineScope{vars: map[string]*routineVar{}, cursors: map[string]*routineCursor{}})
	defer func() { r.scopes = r.scopes[:len(r.scopes)-1] }()
	scope := r.scopes[len(r.scopes)-1]
	err := r.runList(body)
	var leave *routineLeave
	if errors.As(err, &leave) && label != "" && strings.EqualFold(leave.label, label) {
		return nil
	}
	var exit *routineExitTo
	if errors.As(err, &exit) && exit.scope == scope {
		return nil // an EXIT handler declared in this block ran
	}
	if raised, ok := err.(*handlerRaised); ok && raised.from == scope {
		return raised.err // leaving the handler's block: outer handlers may take it
	}
	return err
}

// handlerRaised is an error a handler's body raised (RESIGNAL, or a failing
// statement): as in MySQL it is not handled again by the handlers of the
// block that declared the handler, only by enclosing blocks' (it re-ran
// the same handler forever, overflowing the stack).
type handlerRaised struct {
	err  error
	from *routineScope // the block that declared the handler
}

func (e *handlerRaised) Error() string { return e.err.Error() }
func (e *handlerRaised) Unwrap() error { return e.err }

// runList runs statements in the current scope, handing errors to the
// scope's handlers.
func (r *routineExec) runList(body []query.Statement) error {
	for _, stmt := range body {
		err := r.run(stmt)
		if err == nil || isRoutineControl(err) {
			if err != nil {
				return err
			}
			continue
		}
		h := r.handlerFor(err)
		if h == nil {
			return err
		}
		database := ""
		if sess := sessionFrom(r.ctx); sess != nil {
			database = sess.Database()
		}
		cause := err
		if raised, ok := err.(*handlerRaised); ok {
			cause = raised.err
		}
		r.handling = append(r.handling, conditionOf(cause, database))
		r.running = append(r.running, h.declaredIn)
		herr := r.runHandler(h)
		r.running = r.running[:len(r.running)-1]
		r.handling = r.handling[:len(r.handling)-1]
		if herr != nil {
			if isRoutineControl(herr) {
				return herr
			}
			return &handlerRaised{err: herr, from: h.declaredIn}
		}
		if h.Exit {
			// An EXIT handler leaves the block that declared it, also
			// from inside an IF, CASE or loop body of that block (which
			// run their lists in the block's scope: returning nil here
			// went on with the statement after the IF).
			return &routineExitTo{scope: h.declaredIn}
		}
	}
	return nil
}

// routineExitTo unwinds to the block whose EXIT handler ran.
type routineExitTo struct{ scope *routineScope }

func (e *routineExitTo) Error() string { return "EXIT handler" }

func isRoutineControl(err error) bool {
	switch err.(type) {
	case *routineLeave, *routineIterate, *routineReturn:
		return true
	case *routineExitTo:
		return true
	}
	return false
}

type activeHandler struct {
	*query.DeclareHandlerStmt
	declaredIn *routineScope
}

// handlerFor finds the innermost handler for err's condition.
func (r *routineExec) handlerFor(err error) *activeHandler {
	// Handlers of the blocks whose handler is running (or raised err) are
	// not active: only blocks outside them, or inside the running
	// handler's own body, are searched.
	inactive := map[*routineScope]bool{}
	for _, sc := range r.running {
		inactive[sc] = true
	}
	limit := len(r.scopes)
	if raised, ok := err.(*handlerRaised); ok {
		for i, sc := range r.scopes {
			if sc == raised.from {
				limit = i
				break
			}
		}
		err = raised.err
	}
	for i := limit - 1; i >= 0; i-- {
		if inactive[r.scopes[i]] {
			continue
		}
		for _, h := range r.scopes[i].handlers {
			if handlerMatches(h, err) {
				return &activeHandler{DeclareHandlerStmt: h, declaredIn: r.scopes[i]}
			}
		}
	}
	return nil
}

func handlerMatches(h *query.DeclareHandlerStmt, err error) bool {
	notFound := errors.Is(err, errRoutineNotFound)
	errno, state := routineErrorCode(err)
	for _, c := range h.Conditions {
		switch {
		case c == "NOT FOUND":
			if notFound {
				return true
			}
		case c == "SQLEXCEPTION":
			if !notFound {
				return true
			}
		case strings.HasPrefix(c, "SQLSTATE:"):
			if state != "" && state == c[len("SQLSTATE:"):] {
				return true
			}
			if notFound && c[len("SQLSTATE:"):] == "02000" {
				return true
			}
		case strings.HasPrefix(c, "ERRNO:"):
			if n, convErr := strconv.Atoi(c[len("ERRNO:"):]); convErr == nil && errno != 0 && n == errno {
				return true
			}
			if notFound && c == "ERRNO:1329" {
				return true
			}
		}
	}
	return false
}

// routineErrorCode is the MySQL error number and SQLSTATE of the errors
// handlers commonly name.
func routineErrorCode(err error) (int, string) {
	var sig *catalog.SignalError
	if errors.As(err, &sig) {
		return int(sig.Errno), sig.SQLState
	}
	var dup *catalog.DuplicateKeyError
	if errors.As(err, &dup) {
		return 1062, "23000"
	}
	var fk *catalog.ForeignKeyError
	if errors.As(err, &fk) {
		return 1452, "23000"
	}
	if mapper := routineErrorMapper.Load(); mapper != nil {
		return (*mapper)(err)
	}
	return 0, ""
}

// routineErrorMapper maps other errors to their MySQL error number and
// SQLSTATE for handlers (DECLARE ... HANDLER FOR 1136 / SQLSTATE
// '21S01'); the MySQL protocol package, which owns that mapping,
// registers it (SetRoutineErrorMapper).
var routineErrorMapper atomic.Pointer[func(error) (int, string)]

// SetRoutineErrorMapper registers the mapping from engine errors to MySQL
// error numbers and SQLSTATEs that stored program handlers match against.
func SetRoutineErrorMapper(f func(error) (int, string)) {
	routineErrorMapper.Store(&f)
	catalog.SetErrorCodeMapper(f) // trigger body handlers
}

func (r *routineExec) runHandler(h *activeHandler) error {
	// The handler body runs in the scope it was declared in.
	return r.run(h.Body)
}

// run executes one statement.
func (r *routineExec) run(stmt query.Statement) error {
	switch stmt.(type) {
	case *query.BlockStmt, *query.GetDiagnosticsStmt, *query.DeclareHandlerStmt, *query.DeclareCursorStmt:
	default:
		// Each statement of a body starts a new diagnostics area, as in
		// MySQL: the CALL reports the conditions of the last statement it
		// ran (a warning followed by SET x = 1 leaves none).
		catalog.ResetWarnings()
	}
	if n := len(r.handling); n > 0 {
		if _, block := stmt.(*query.BlockStmt); !block {
			if _, get := stmt.(*query.GetDiagnosticsStmt); !get {
				r.handling[n-1].cleared = true // CURRENT area cleared
			}
		}
	}
	switch s := stmt.(type) {
	case *query.GetDiagnosticsStmt:
		var conds []diagCondition
		if n := len(r.handling); n > 0 && (s.Stacked || !r.handling[n-1].cleared) {
			conds = r.handling[n-1:]
		}
		var rowCount interface{} = int64(0)
		if sess := sessionFrom(r.ctx); sess != nil {
			rowCount = sess.rowCount()
		}
		return getDiagnostics(s, conds, rowCount, r.eval, func(target string, v interface{}) error {
			if strings.HasPrefix(target, "@") {
				r.userVars.SetUserVariable(target[1:], v)
				return nil
			}
			return r.assign(target, v)
		})
	case *query.DeclareVarStmt:
		def, err := r.eval(s.Default)
		if err != nil {
			return err
		}
		scope := r.scopes[len(r.scopes)-1]
		for _, name := range s.Names {
			fitted, err := fitRoutineValue(def, s.Type, name)
			if err != nil {
				return err
			}
			scope.vars[strings.ToLower(name)] = &routineVar{value: fitted, typ: s.Type}
		}
		return nil
	case *query.DeclareCursorStmt:
		r.scopes[len(r.scopes)-1].cursors[strings.ToLower(s.Name)] = &routineCursor{query: s.Query}
		return nil
	case *query.DeclareHandlerStmt:
		scope := r.scopes[len(r.scopes)-1]
		scope.handlers = append(scope.handlers, s)
		return nil
	case *query.OpenCursorStmt:
		c, err := r.cursor(s.Name)
		if err != nil {
			return err
		}
		if c.open {
			return fmt.Errorf("Cursor is already open") //nolint:staticcheck // MySQL's message (1325)
		}
		rows, err := r.db.query(r.ctx, "", r.bind(c.query), nil)
		if err != nil {
			return err
		}
		c.rows, c.pos, c.open, c.width = rows.rows, 0, true, len(rows.columns)
		_ = rows.Close()
		return nil
	case *query.FetchCursorStmt:
		c, err := r.cursor(s.Name)
		if err != nil {
			return err
		}
		if !c.open {
			return fmt.Errorf("Cursor is not open") //nolint:staticcheck // MySQL's message (1326)
		}
		if c.width != len(s.Into) {
			// Checked before any row is read, as MySQL does.
			return fmt.Errorf("Incorrect number of FETCH variables") //nolint:staticcheck // MySQL's message (1328)
		}
		if c.pos >= len(c.rows) {
			return errRoutineNotFound
		}
		row := c.rows[c.pos]
		c.pos++
		if len(row) != len(s.Into) {
			return fmt.Errorf("Incorrect number of FETCH variables") //nolint:staticcheck // MySQL's message (1328)
		}
		return r.assignRow(s.Into, row)
	case *query.CloseCursorStmt:
		c, err := r.cursor(s.Name)
		if err != nil {
			return err
		}
		if !c.open {
			return fmt.Errorf("Cursor is not open") //nolint:staticcheck // MySQL's message (1326)
		}
		c.rows, c.open = nil, false
		return nil
	case *query.BlockStmt:
		return r.runBlock(s.Body, s.Label)
	case *query.IfStmt:
		for i, c := range s.Conds {
			ok, err := r.cond(c)
			if err != nil {
				return err
			}
			if ok {
				return r.runList(s.Bodies[i])
			}
		}
		return r.runList(s.Else)
	case *query.CaseStmt:
		var value interface{}
		if s.Value != nil {
			v, err := r.eval(s.Value)
			if err != nil {
				return err
			}
			value = v
		}
		for i, w := range s.Whens {
			var match bool
			if s.Value != nil {
				eq := &query.BinaryExpr{Left: routineLiteral(value), Operator: query.TokenEq, Right: w}
				ok, err := r.cond(eq)
				if err != nil {
					return err
				}
				match = ok
			} else {
				ok, err := r.cond(w)
				if err != nil {
					return err
				}
				match = ok
			}
			if match {
				return r.runList(s.Bodies[i])
			}
		}
		if !s.HasElse {
			return fmt.Errorf("Case not found for CASE statement") //nolint:staticcheck // MySQL's message (1339)
		}
		return r.runList(s.Else)
	case *query.WhileStmt:
		return r.loop(s.Label, func() (bool, error) { return r.cond(s.Cond) }, s.Body, nil)
	case *query.RepeatStmt:
		return r.loop(s.Label, nil, s.Body, s.Until)
	case *query.LoopStmt:
		return r.loop(s.Label, nil, s.Body, nil)
	case *query.LeaveStmt:
		return &routineLeave{label: s.Label}
	case *query.IterateStmt:
		return &routineIterate{label: s.Label}
	case *query.ReturnStmt:
		v, err := r.eval(s.Value)
		if err != nil {
			return err
		}
		return &routineReturn{value: v}
	case *query.SignalStmt:
		return r.signal(s)
	case *query.SetVarStmt:
		return r.set(s)
	case *query.SelectStmt:
		if len(s.Into) > 0 {
			return r.selectInto(s)
		}
	}
	return r.statement(stmt)
}

// loop runs a WHILE (before), REPEAT (until) or LOOP body.
func (r *routineExec) loop(label string, before func() (bool, error), body []query.Statement, until query.Expression) error {
	for i := 0; ; i++ {
		if i >= maxRoutineLoopIterations {
			return fmt.Errorf("loop %s ran more than %d times", label, maxRoutineLoopIterations)
		}
		if err := r.ctx.Err(); err != nil {
			return err
		}
		if before != nil {
			ok, err := before()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		err := r.runList(body)
		var leave *routineLeave
		var iterate *routineIterate
		switch {
		case errors.As(err, &leave) && label != "" && strings.EqualFold(leave.label, label):
			return nil
		case errors.As(err, &iterate) && label != "" && strings.EqualFold(iterate.label, label):
			// next iteration
		case err != nil:
			return err
		}
		if until != nil {
			done, err := r.cond(until)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
		}
	}
}

func (r *routineExec) signal(s *query.SignalStmt) error {
	var base *diagCondition
	if n := len(r.handling); n > 0 {
		base = &r.handling[n-1]
	}
	sig, err := signalError(s, base, r.eval) // get_diagnostics.go
	if err != nil {
		return err
	}
	return raiseSignal(sig)
}

// set runs SET: assignments to variables in scope are interpreted, the
// others (user and system variables) run as a SET statement.
func (r *routineExec) set(s *query.SetVarStmt) error {
	local := false
	for _, a := range s.Assignments {
		if r.lookup(a.Name) != nil {
			local = true
		}
	}
	if !local {
		return r.statement(s)
	}
	for _, a := range s.Assignments {
		v, err := r.eval(a.Value)
		if err != nil {
			return err
		}
		if r.lookup(a.Name) == nil && !strings.HasPrefix(a.Name, "@") {
			return fmt.Errorf("Unknown system variable '%s'", a.Name) //nolint:staticcheck // MySQL's message (1193)
		}
		if err := r.assign(a.Name, v); err != nil {
			return err
		}
	}
	return nil
}

// selectInto runs SELECT ... INTO: one row assigns the variables, none is
// NOT FOUND (vars unchanged unless a handler takes it), more is 1172.
func (r *routineExec) selectInto(s *query.SelectStmt) error {
	cp := *s
	cp.Into = nil
	rows, err := r.db.query(r.ctx, "", r.bind(&cp), nil)
	if err != nil {
		return err
	}
	defer rows.Close()
	if sess := sessionFrom(r.ctx); sess != nil && len(rows.rows) <= 1 {
		sess.recordSelectInto(int64(len(rows.rows))) // ROW_COUNT(), as in MySQL
	}
	switch len(rows.rows) {
	case 0:
		if r.handlerFor(errRoutineNotFound) != nil {
			return errRoutineNotFound
		}
		catalog.NoteWarning(errRoutineNotFound) // MySQL's warning 1329
		return nil
	case 1:
		return r.assignRow(s.Into, rows.rows[0])
	}
	return fmt.Errorf("Result consisted of more than one row") //nolint:staticcheck // MySQL's message (1172)
}

func (r *routineExec) assignRow(into []string, row []interface{}) error {
	if len(into) != len(row) {
		return fmt.Errorf("The used SELECT statements have a different number of columns") //nolint:staticcheck // MySQL's message (1222)
	}
	for i, name := range into {
		if err := r.assign(name, row[i]); err != nil {
			return err
		}
	}
	return nil
}

// statement runs a plain SQL statement with the variables substituted.
func (r *routineExec) statement(stmt query.Statement) error {
	if call, ok := stmt.(*query.CallProcedureStmt); ok {
		return r.call(call)
	}
	sub := r.bind(stmt)
	// t PARTITION (p, ...) in a body (partition_selection.go).
	sub, err := r.db.applyPartitionSelection(sub)
	if err != nil {
		return err
	}
	resultSet := isProcedureResultStatement(stmt)
	if ex, ok := sub.(*query.ExecutePreparedStmt); ok {
		// EXECUTE of a prepared SELECT is a result set of the CALL too.
		if _, inner, _, err := r.db.preparedExecution(r.ctx, ex); err == nil && isProcedureResultStatement(inner) {
			resultSet = true
		}
	}
	if resultSet {
		rows, err := r.db.query(r.ctx, "", sub, nil)
		if err != nil {
			r.statementFailed()
			return err
		}
		if !r.capture {
			// CALL through Exec: the result set is read and dropped, as
			// a client discarding it would ("unsupported statement type").
			return rows.Close()
		}
		if r.rows != nil {
			// Every SELECT of the procedure is a result set of the CALL,
			// in order (NextResultSet).
			r.rows.more = append(r.rows.more, rows)
			return nil
		}
		r.rows = rows
		return nil
	}
	res, err := r.db.execute(r.ctx, "", sub, nil)
	if err != nil {
		r.statementFailed()
		return err
	}
	r.affected += res.RowsAffected
	if sess := sessionFrom(r.ctx); sess != nil {
		// ROW_COUNT() and LAST_INSERT_ID() inside the body read the body's
		// own statements, as in MySQL (they read the CALL's caller's).
		sess.recordResult(sub, res)
	}
	return nil
}

// statementFailed records a body statement that failed: ROW_COUNT() and a
// handler's GET DIAGNOSTICS ROW_COUNT read -1 after it, as in MySQL.
func (r *routineExec) statementFailed() {
	if sess := sessionFrom(r.ctx); sess != nil {
		sess.mu.Lock()
		sess.recordFailedLocked()
		sess.mu.Unlock()
	}
}

// routineLiteral is a value as an expression.
func routineLiteral(v interface{}) query.Expression {
	return paramLiteral(v)
}

// selectIntoUserVariables runs SELECT ... INTO @v[, @w] outside a stored
// program: one row sets the session's user variables, none leaves them,
// more is MySQL's 1172.
func (db *DB) selectIntoUserVariables(ctx context.Context, s *query.SelectStmt, args []interface{}) (Result, error) {
	for _, name := range s.Into {
		if !strings.HasPrefix(name, "@") || strings.HasPrefix(name, "@@") {
			return Result{}, fmt.Errorf("Undeclared variable: %s", name) //nolint:staticcheck // MySQL's message (1327)
		}
	}
	cp := *s
	cp.Into = nil
	rows, err := db.query(ctx, "", &cp, args)
	if err != nil {
		return Result{}, err
	}
	defer rows.Close()
	switch len(rows.rows) {
	case 0:
		return Result{}, nil
	case 1:
	default:
		return Result{}, fmt.Errorf("Result consisted of more than one row") //nolint:staticcheck // MySQL's message (1172)
	}
	row := rows.rows[0]
	if len(row) != len(s.Into) {
		return Result{}, fmt.Errorf("The used SELECT statements have a different number of columns") //nolint:staticcheck // MySQL's message (1222)
	}
	sess := sessionFrom(ctx)
	if sess == nil {
		return Result{}, fmt.Errorf("SELECT ... INTO @variable needs a session")
	}
	for i, name := range s.Into {
		sess.SetUserVariable(name[1:], row[i])
	}
	return Result{RowsAffected: 1}, nil
}

// call runs a CALL inside a stored program: an OUT or INOUT parameter
// given one of the program's variables writes its value back to that
// variable, as in MySQL (CREATE PROCEDURE incr(INOUT x INT) CALL inc(x)
// left x unchanged: the variable was bound as a literal).
func (r *routineExec) call(call *query.CallProcedureStmt) error {
	vars := make([]string, len(call.Args))
	for i, a := range call.Args {
		if id, ok := a.Expr.(*query.Identifier); ok && a.Name == "" && a.Var == "" && r.lookup(id.Name) != nil {
			vars[i] = id.Name
		}
	}
	sub, _ := r.bind(call).(*query.CallProcedureStmt)
	if sub == nil {
		sub = call
	}
	res, rows, columns, values, err := r.db.runCallProcedure(r.ctx, sub, nil, false)
	if err != nil {
		return err
	}
	if rows != nil {
		_ = rows.Close()
	}
	r.affected += res.RowsAffected
	proc, err := r.db.catalog.GetProcedure(call.Name)
	if err != nil {
		return nil //nolint:nilerr // the call ran; nothing to write back
	}
	for i, param := range proc.Params {
		if param == nil || i >= len(vars) || vars[i] == "" || (param.Mode != query.TokenOut && param.Mode != query.TokenInout) {
			continue
		}
		for j, name := range columns {
			if name == param.Name && j < len(values) {
				if err := r.assign(vars[i], values[j]); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}
