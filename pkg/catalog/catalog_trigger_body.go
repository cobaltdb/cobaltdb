package catalog

import (
	"context"
	"fmt"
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
// newRow, the row a BEFORE trigger's statement is about to store.
func (c *Catalog) executeTriggerStatements(ctx context.Context, body []query.Statement, newRow, oldRow []interface{}, columns []ColumnDef) error {
	eval := func(expr query.Expression) (interface{}, error) {
		return evaluateExpression(c, nil, nil, c.resolveTriggerExpr(expr, newRow, oldRow, columns), nil)
	}
	for _, stmt := range body {
		switch s := stmt.(type) {
		case *query.SetNewStmt:
			if newRow == nil {
				return fmt.Errorf("there is no NEW row in this trigger")
			}
			for i, name := range s.Columns {
				idx := -1
				for j := range columns {
					if strings.EqualFold(columns[j].Name, name) {
						idx = j
						break
					}
				}
				if idx < 0 || idx >= len(newRow) {
					return fmt.Errorf("unknown column '%s' in NEW", name)
				}
				v, err := eval(s.Values[i])
				if err != nil {
					return err
				}
				newRow[idx] = v
			}
		case *query.IfStmt:
			branch := s.Else
			for i, cond := range s.Conds {
				v, err := eval(cond)
				if err != nil {
					return err
				}
				if v != nil && toBool(v) {
					branch = s.Bodies[i]
					break
				}
			}
			if err := c.executeTriggerStatements(ctx, branch, newRow, oldRow, columns); err != nil {
				return err
			}
		case *query.SignalStmt:
			sig := &SignalError{SQLState: s.SQLState, Errno: 1644, Message: "Unhandled user-defined exception condition"}
			if s.Message != nil {
				v, err := eval(s.Message)
				if err != nil {
					return err
				}
				sig.Message = ValueToStringKey(v)
			}
			if s.Errno != nil {
				v, err := eval(s.Errno)
				if err != nil {
					return err
				}
				if n, ok := toInt(v); ok && n > 0 && n < 65536 {
					sig.Errno = uint16(n)
				}
			}
			return sig
		default:
			if err := c.executeTriggerStatement(ctx, c.resolveTriggerRefs(stmt, newRow, oldRow, columns)); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateTriggerBody rejects SET NEW where MySQL does: outside BEFORE
// triggers and in DELETE triggers.
func validateTriggerBody(stmt *query.CreateTriggerStmt) error {
	var check func(body []query.Statement) error
	check = func(body []query.Statement) error {
		for _, s := range body {
			switch b := s.(type) {
			case *query.SetNewStmt:
				if !strings.EqualFold(stmt.Event, "INSERT") && !strings.EqualFold(stmt.Event, "UPDATE") {
					return fmt.Errorf("there is no NEW row in on %s trigger", strings.ToUpper(stmt.Event))
				}
				if !strings.EqualFold(stmt.Time, "BEFORE") {
					return fmt.Errorf("updating of NEW row is not allowed in after trigger")
				}
			case *query.IfStmt:
				for _, body := range b.Bodies {
					if err := check(body); err != nil {
						return err
					}
				}
				if err := check(b.Else); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return check(stmt.Body)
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
