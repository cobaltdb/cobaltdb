package catalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SignalError is the error a SIGNAL statement raises: MySQL reports it with
// its own SQLSTATE and message (error 1644 unless MYSQL_ERRNO says
// otherwise).
type SignalError struct {
	SQLState string
	Message  string
	Errno    uint16
}

func (e *SignalError) Error() string { return e.Message }

// executeTriggerStatements runs trigger body statements in order. NEW and
// OLD references are resolved when each statement runs, so a statement sees
// the NEW values earlier SET NEW statements assigned; SET NEW writes into
// newRow, the row a BEFORE trigger's statement is about to store. Bodies
// may declare local variables and use SET, SELECT ... INTO, IF, CASE,
// WHILE, REPEAT, LOOP/LEAVE/ITERATE and nested blocks, as in MySQL.
func (c *Catalog) executeTriggerStatements(ctx context.Context, body []query.Statement, newRow, oldRow []interface{}, columns []ColumnDef) error {
	f := &triggerFrame{c: c, ctx: ctx, newRow: newRow, oldRow: oldRow, columns: columns}
	return f.block(body, "")
}

// triggerFrame is a running trigger body: its row and local variables.
type triggerFrame struct {
	c              *Catalog
	ctx            context.Context
	newRow, oldRow []interface{}
	columns        []ColumnDef
	names, types   []string
	values         []interface{}
	handlers       handlerStack // catalog_trigger_handlers.go
}

func (f *triggerFrame) vars() map[string]interface{} {
	out := make(map[string]interface{}, len(f.names))
	for i, n := range f.names {
		out[strings.ToLower(n)] = f.values[i]
	}
	return out
}

func (f *triggerFrame) find(name string) int {
	for i := len(f.names) - 1; i >= 0; i-- {
		if strings.EqualFold(f.names[i], name) {
			return i
		}
	}
	return -1
}

func (f *triggerFrame) eval(expr query.Expression) (interface{}, error) {
	if expr == nil {
		return nil, nil
	}
	resolved := f.c.resolveTriggerExpr(query.BindUserVariablesExpr(expr, boundUserVariables()), f.newRow, f.oldRow, f.columns)
	return evaluateExpression(f.c, nil, nil, BindRoutineExpression(resolved, f.vars()), nil)
}

func (f *triggerFrame) cond(expr query.Expression) (bool, error) {
	v, err := f.eval(expr)
	if err != nil {
		return false, err
	}
	return v != nil && toBool(v), nil
}

func (f *triggerFrame) assign(name string, v interface{}) error {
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
	f.values[i] = v
	return nil
}

func (f *triggerFrame) block(body []query.Statement, label string) error {
	start := len(f.names)
	scope := f.handlers.push()
	defer func() {
		f.names, f.types, f.values = f.names[:start], f.types[:start], f.values[:start]
		f.handlers.pop()
	}()
	err := f.list(body)
	var leave *fnLeave
	if errors.As(err, &leave) && label != "" && strings.EqualFold(leave.label, label) {
		return nil
	}
	return f.handlers.leave(err, scope)
}

func (f *triggerFrame) list(body []query.Statement) error {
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

func (f *triggerFrame) run(stmt query.Statement) error {
	switch s := stmt.(type) {
	case *query.SetNewStmt:
		if f.newRow == nil {
			return fmt.Errorf("there is no NEW row in this trigger")
		}
		for i, name := range s.Columns {
			idx := -1
			for j := range f.columns {
				if strings.EqualFold(f.columns[j].Name, name) {
					idx = j
					break
				}
			}
			if idx < 0 || idx >= len(f.newRow) {
				return fmt.Errorf("unknown column '%s' in NEW", name)
			}
			v, err := f.eval(s.Values[i])
			if err != nil {
				return err
			}
			f.newRow[idx] = v
		}
		return nil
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
			f.names, f.types, f.values = append(f.names, name), append(f.types, s.Type), append(f.values, v)
		}
		return nil
	case *query.SetVarStmt:
		handled := len(s.Assignments) > 0
		for _, a := range s.Assignments {
			if _, user := userVariableName(a.Name); f.find(a.Name) < 0 && !user {
				handled = false
			}
		}
		if !handled {
			break
		}
		store := boundUserVariables()
		for _, a := range s.Assignments {
			v, err := f.eval(a.Value)
			if err != nil {
				return err
			}
			if user, ok := userVariableName(a.Name); ok && f.find(a.Name) < 0 {
				// SET @v = ...: the session's user variable.
				if store != nil {
					store.SetUserVariable(user, v)
				}
				continue
			}
			if err := f.assign(a.Name, v); err != nil {
				return err
			}
		}
		return nil
	case *query.IfStmt:
		for i, cond := range s.Conds {
			ok, err := f.cond(cond)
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
			cond := w
			if s.Value != nil {
				cond = &query.BinaryExpr{Left: s.Value, Operator: query.TokenEq, Right: w}
			}
			ok, err := f.cond(cond)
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
	case *query.BlockStmt:
		return f.block(s.Body, s.Label)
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
	resolved := f.c.resolveTriggerRefs(query.BindUserVariables(stmt, boundUserVariables()), f.newRow, f.oldRow, f.columns)
	return f.c.executeTriggerStatement(f.ctx, BindRoutineVariables(resolved, f.vars()))
}

func (f *triggerFrame) loop(label string, before query.Expression, body []query.Statement, until query.Expression) error {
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

// selectInto runs SELECT ... INTO in a trigger: one row assigns, none
// leaves the variables, more is MySQL's 1172.
func (f *triggerFrame) selectInto(s *query.SelectStmt) error {
	q := *s
	q.Into = nil
	resolved := f.c.resolveTriggerQuery(&q, f.newRow, f.oldRow, f.columns)
	bound, ok := BindRoutineVariables(resolved, f.vars()).(*query.SelectStmt)
	if !ok {
		return fmt.Errorf("SELECT ... INTO: unexpected statement")
	}
	_, rows, err := f.c.selectLocked(bound, nil)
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

// validateTriggerBody checks a trigger's NEW and OLD references as MySQL
// does when it is created: SET NEW outside BEFORE triggers and any SET OLD
// is 1362, NEW in a DELETE trigger or OLD in an INSERT trigger 1363, a
// column the table lacks 1054. columns is nil when the table's columns are
// unknown (a view).
func validateTriggerBody(stmt *query.CreateTriggerStmt, columns []ColumnDef) error {
	event := strings.ToUpper(stmt.Event)
	before := strings.EqualFold(stmt.Time, "BEFORE")
	row := func(name, col string, set bool) error {
		upper := strings.ToUpper(name)
		if set {
			if upper == "OLD" {
				return fmt.Errorf("Updating of OLD row is not allowed in trigger") //nolint:staticcheck // MySQL's message (1362)
			}
			if event == "DELETE" {
				return fmt.Errorf("There is no NEW row in on DELETE trigger") //nolint:staticcheck // MySQL's message (1363)
			}
			if !before {
				return fmt.Errorf("Updating of NEW row is not allowed in after trigger") //nolint:staticcheck // MySQL's message (1362)
			}
		}
		if (upper == "OLD" && event == "INSERT") || (upper == "NEW" && event == "DELETE") {
			return fmt.Errorf("There is no %s row in on %s trigger", upper, event) //nolint:staticcheck // MySQL's message (1363)
		}
		if columns != nil {
			for _, c := range columns {
				if strings.EqualFold(c.Name, col) {
					return nil
				}
			}
			return fmt.Errorf("Unknown column '%s' in '%s'", col, upper) //nolint:staticcheck // MySQL's message (1054)
		}
		return nil
	}
	var firstErr error
	note := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
	}
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if firstErr != nil || !v.IsValid() {
			return
		}
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			switch n := v.Interface().(type) {
			case *query.QualifiedIdentifier:
				if strings.EqualFold(n.Table, "NEW") || strings.EqualFold(n.Table, "OLD") {
					note(row(n.Table, n.Column, false))
				}
				return
			case *query.SetNewStmt:
				for i, col := range n.Columns {
					if i < len(n.Values) {
						walk(reflect.ValueOf(n.Values[i]))
					}
					note(row("NEW", col, true))
				}
				return
			case *query.SetVarStmt:
				for _, a := range n.Assignments {
					walk(reflect.ValueOf(a.Value))
					name := strings.ReplaceAll(a.Name, " ", "") // "OLD . b"
					if dot := strings.IndexByte(name, '.'); dot > 0 && !strings.HasPrefix(name, "@") {
						if q := name[:dot]; strings.EqualFold(q, "NEW") || strings.EqualFold(q, "OLD") {
							note(row(q, name[dot+1:], true))
						}
					}
				}
				return
			}
			walk(v.Elem())
		case reflect.Interface:
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	for _, st := range stmt.Body {
		walk(reflect.ValueOf(st))
	}
	return firstErr
}

// rowChanged reports whether a BEFORE trigger changed the row.
func rowChanged(before, after []interface{}) bool {
	for i := range after {
		if i >= len(before) {
			return true
		}
		a, b := before[i], after[i]
		if (a == nil) != (b == nil) || (a != nil && compareValues(a, b) != 0) {
			return true
		}
	}
	return false
}

// runBeforeUpdateTriggers runs a row's BEFORE UPDATE triggers. As in
// MySQL, the row's NOT NULL, type and CHECK constraints (and generated
// columns) are checked after they ran, so SET NEW can repair a row; the
// update paths skip that check when hasBefore. When SET NEW changed the
// row, its foreign keys are checked again too. UNIQUE is re-checked only
// at COMMIT (buffered writes).
func (c *Catalog) runBeforeUpdateTriggers(table *TableDef, newRow, args []interface{}, hasBefore bool, run func() error) error {
	if !hasBefore {
		return run()
	}
	before := append([]interface{}(nil), newRow...)
	if err := run(); err != nil {
		return err
	}
	if !rowChanged(before, newRow) {
		return c.validateRowNonFKConstraints(table, newRow, args)
	}
	return c.validateRowAgainstConstraints(table, newRow, args)
}

// hasBeforeTrigger reports whether triggers holds a BEFORE trigger.
func hasBeforeTrigger(triggers []*query.CreateTriggerStmt) bool {
	for _, t := range triggers {
		if strings.EqualFold(t.Time, "BEFORE") {
			return true
		}
	}
	return false
}

// hasBeforeTriggerLocked reports whether table has a BEFORE trigger for
// event. Callers hold c.mu.
func (c *Catalog) hasBeforeTriggerLocked(table, event string) bool {
	for _, t := range c.triggers {
		if t.Table == table && t.Event == event && strings.EqualFold(t.Time, "BEFORE") {
			return true
		}
	}
	return false
}
