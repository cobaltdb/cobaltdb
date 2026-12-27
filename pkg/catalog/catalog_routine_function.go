package catalog

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Stored function bodies. A function whose body is more than RETURN expr
// runs here, inside expression evaluation: its parameters and local
// variables are the columns of a one-row evaluation context, and the body
// may DECLARE variables, SET them, branch (IF, CASE), loop (WHILE,
// REPEAT, LOOP with LEAVE/ITERATE), read with SELECT ... INTO (run as a
// subquery) and RETURN. Statements that write are not allowed in a
// function here. Procedures run in the engine (pkg/engine/routine_exec.go).

const maxFunctionLoopIterations = 10_000_000

type fnLeave struct{ label string }

func (e *fnLeave) Error() string { return "LEAVE " + e.label + " outside its block" }

type fnIterate struct{ label string }

func (e *fnIterate) Error() string { return "ITERATE " + e.label + " outside its loop" }

type fnReturn struct{ value interface{} }

func (e *fnReturn) Error() string { return "RETURN" }

type fnFrame struct {
	ctx      *EvalContext
	types    []string     // declared type per column ("" for parameters)
	handlers handlerStack // catalog_trigger_handlers.go
}

// runFunctionBody runs fn's body with ctx holding the parameters.
func (ctx *EvalContext) runFunctionBody(fn *query.CreateProcedureStmt) (interface{}, error) {
	f := &fnFrame{ctx: ctx, types: make([]string, len(ctx.Columns))}
	for i, p := range fn.Params {
		if i < len(f.types) {
			f.types[i] = p.TypeText // SET p = ... keeps the parameter's type
		}
	}
	err := f.block(fn.Body, "")
	var ret *fnReturn
	if errors.As(err, &ret) {
		return ret.value, nil
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("FUNCTION %s ended without RETURN", fn.Name) //nolint:staticcheck // MySQL's message (1321)
}

func (f *fnFrame) find(name string) int {
	for i := len(f.ctx.Columns) - 1; i >= 0; i-- {
		if strings.EqualFold(f.ctx.Columns[i].Name, name) {
			return i
		}
	}
	return -1
}

func (f *fnFrame) eval(e query.Expression) (interface{}, error) {
	if e == nil {
		return nil, nil
	}
	return f.ctx.evaluate(e)
}

func (f *fnFrame) assign(name string, v interface{}) error {
	i := f.find(name)
	if i < 0 {
		return fmt.Errorf("Undeclared variable: %s", name) //nolint:staticcheck // MySQL's message (1327)
	}
	if f.types[i] != "" && v != nil {
		fitted, err := FitToDeclaredType(v, f.types[i], name)
		if err != nil {
			return err
		}
		v = fitted
	}
	f.ctx.Row[i] = v
	return nil
}

func (f *fnFrame) block(body []query.Statement, label string) error {
	start := len(f.ctx.Columns)
	scope := f.handlers.push()
	defer func() {
		f.ctx.Columns = f.ctx.Columns[:start]
		f.ctx.Row = f.ctx.Row[:start]
		f.types = f.types[:start]
		f.handlers.pop()
	}()
	err := f.list(body)
	var leave *fnLeave
	if errors.As(err, &leave) && label != "" && strings.EqualFold(leave.label, label) {
		return nil
	}
	return f.handlers.leave(err, scope)
}

func (f *fnFrame) list(body []query.Statement) error {
	for _, stmt := range body {
		err := f.run(stmt)
		if err == nil || triggerControl(err) {
			if err != nil {
				return err
			}
			continue
		}
		if err = f.handlers.handle(err, f.run); err != nil {
			return err
		}
	}
	return nil
}

func (f *fnFrame) cond(e query.Expression) (bool, error) {
	v, err := f.eval(e)
	if err != nil {
		return false, err
	}
	return toBool(v), nil
}

func (f *fnFrame) run(stmt query.Statement) error {
	switch s := stmt.(type) {
	case *query.DeclareVarStmt:
		def, err := f.eval(s.Default)
		if err != nil {
			return err
		}
		for _, name := range s.Names {
			v := def
			if v != nil {
				if v, err = FitToDeclaredType(v, s.Type, name); err != nil {
					return err
				}
			}
			f.ctx.Columns = append(f.ctx.Columns, ColumnDef{Name: name, SQLType: s.Type, Type: storageClassOf(s.Type)})
			f.ctx.Row = append(f.ctx.Row, v)
			f.types = append(f.types, s.Type)
		}
		return nil
	case *query.SetVarStmt:
		if len(s.Assignments) == 0 {
			return fmt.Errorf("unsupported SET in a stored function")
		}
		for _, a := range s.Assignments {
			v, err := f.eval(a.Value)
			if err != nil {
				return err
			}
			if err := f.assign(a.Name, v); err != nil {
				return err
			}
		}
		return nil
	case *query.ReturnStmt:
		v, err := f.eval(s.Value)
		if err != nil {
			return err
		}
		return &fnReturn{value: v}
	case *query.BlockStmt:
		return f.block(s.Body, s.Label)
	case *query.IfStmt:
		for i, c := range s.Conds {
			ok, err := f.cond(c)
			if err != nil {
				return err
			}
			if ok {
				return f.list(s.Bodies[i])
			}
		}
		return f.list(s.Else)
	case *query.CaseStmt:
		for i, w := range s.Whens {
			c := w
			if s.Value != nil {
				c = &query.BinaryExpr{Left: s.Value, Operator: query.TokenEq, Right: w}
			}
			ok, err := f.cond(c)
			if err != nil {
				return err
			}
			if ok {
				return f.list(s.Bodies[i])
			}
		}
		if !s.HasElse {
			return fmt.Errorf("Case not found for CASE statement") //nolint:staticcheck // MySQL's message (1339)
		}
		return f.list(s.Else)
	case *query.WhileStmt:
		return f.loop(s.Label, s.Cond, s.Body, nil)
	case *query.RepeatStmt:
		return f.loop(s.Label, nil, s.Body, s.Until)
	case *query.LoopStmt:
		return f.loop(s.Label, nil, s.Body, nil)
	case *query.LeaveStmt:
		return &fnLeave{label: s.Label}
	case *query.IterateStmt:
		return &fnIterate{label: s.Label}
	case *query.DeclareHandlerStmt:
		f.handlers.declare(s)
		return nil
	case *query.SignalStmt:
		return f.handlers.signal(s, f.eval)
	case *query.SelectStmt:
		if len(s.Into) > 0 {
			return f.selectInto(s)
		}
	}
	return fmt.Errorf("statement %T is not supported in a stored function", stmt)
}

func (f *fnFrame) loop(label string, before query.Expression, body []query.Statement, until query.Expression) error {
	for i := 0; ; i++ {
		if i >= maxFunctionLoopIterations {
			return fmt.Errorf("loop %s ran more than %d times", label, maxFunctionLoopIterations)
		}
		if before != nil {
			ok, err := f.cond(before)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		err := f.block(body, "")
		var leave *fnLeave
		var iterate *fnIterate
		switch {
		case errors.As(err, &leave) && label != "" && strings.EqualFold(leave.label, label):
			return nil
		case errors.As(err, &iterate) && label != "" && strings.EqualFold(iterate.label, label):
		case err != nil:
			return err
		}
		if until != nil {
			done, err := f.cond(until)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
		}
	}
}

// selectInto runs SELECT ... INTO as a subquery reading the variables as
// outer references: one row assigns, none leaves the variables, more is
// MySQL's 1172.
func (f *fnFrame) selectInto(s *query.SelectStmt) error {
	q := *s
	q.Into = nil
	resolved := f.ctx.Catalog.resolveOuterRefsForSubquery(&q, f.ctx.Row, f.ctx.Columns)
	_, rows, err := f.ctx.Catalog.runSubquery(&q, resolved, f.ctx.Args)
	if err != nil {
		return err
	}
	switch len(rows) {
	case 0:
		return errNoData() // NOT FOUND: a handler or a warning
	case 1:
		if len(rows[0]) != len(s.Into) {
			return fmt.Errorf("The used SELECT statements have a different number of columns") //nolint:staticcheck // MySQL's message (1222)
		}
		for i, name := range s.Into {
			if err := f.assign(name, rows[0][i]); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("Result consisted of more than one row") //nolint:staticcheck // MySQL's message (1172)
}
