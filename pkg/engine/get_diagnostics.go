package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// GET DIAGNOSTICS reads the diagnostics area: inside a stored program's
// handler, the condition that activated the handler (CURRENT and STACKED
// alike); elsewhere the session's last statement's conditions. It does
// not clear them (readsDiagnostics).

// diagCondition is one condition's information items.
type diagCondition struct {
	errno   int
	state   string
	message string
	// cleared is set once a statement of the handler it activated runs:
	// that empties the CURRENT diagnostics area, STACKED keeps it.
	cleared bool
	err     error // the condition's error (RESIGNAL raises it again)
}

// conditionOf describes err as GET DIAGNOSTICS reports it.
func conditionOf(err error, database string) diagCondition {
	errno, state := routineErrorCode(err)
	c := diagCondition{errno: errno, state: state, message: err.Error(), err: err}
	if format := conditionFormatter.Load(); format != nil {
		code, msg := (*format)(err, database)
		c.message = msg
		if c.errno == 0 {
			c.errno = code
		}
	}
	if c.state == "" {
		c.state = "HY000"
	}
	return c
}

// item is one condition information item's value.
func (c diagCondition) item(name string) interface{} {
	switch name {
	case "MESSAGE_TEXT":
		return c.message
	case "MYSQL_ERRNO":
		return int64(c.errno)
	case "RETURNED_SQLSTATE":
		return c.state
	case "CLASS_ORIGIN", "SUBCLASS_ORIGIN":
		// SQLSTATE classes the SQL standard defines are 'ISO 9075'.
		switch c.state[:2] {
		case "00", "01", "02", "07", "08", "0A", "21", "22", "23", "24", "25", "26", "27", "28", "2A", "2B",
			"2C", "2D", "2E", "33", "34", "35", "37", "3C", "3D", "3F", "40", "42", "44", "HZ":
			if name == "CLASS_ORIGIN" || c.state[2:] == "000" {
				return "ISO 9075"
			}
		}
		return "MySQL"
	}
	return ""
}

// getDiagnostics runs GET DIAGNOSTICS with the given conditions and
// statement row count, assigning each item through assign.
func getDiagnostics(s *query.GetDiagnosticsStmt, conds []diagCondition, rowCount interface{},
	condNumber func(query.Expression) (interface{}, error), assign func(target string, v interface{}) error) error {
	if s.Condition == nil {
		for _, it := range s.Items {
			var v interface{} = int64(len(conds))
			if it.Item == "ROW_COUNT" {
				v = rowCount
			}
			if err := assign(it.Target, v); err != nil {
				return err
			}
		}
		return nil
	}
	nv, err := condNumber(s.Condition)
	if err != nil {
		return err
	}
	n, ok := nv.(int64)
	if !ok || n < 1 || int(n) > len(conds) {
		return nil // MySQL: a warning (1758), the targets keep their values
	}
	c := conds[n-1]
	for _, it := range s.Items {
		if err := assign(it.Target, c.item(it.Item)); err != nil {
			return err
		}
	}
	return nil
}

// executeGetDiagnostics runs GET DIAGNOSTICS outside stored programs,
// from the session's diagnostics.
func (db *DB) executeGetDiagnostics(ctx context.Context, s *query.GetDiagnosticsStmt) error {
	sess := sessionFrom(ctx)
	if sess == nil {
		return fmt.Errorf("GET DIAGNOSTICS needs a session")
	}
	var conds []diagCondition
	for _, d := range sess.Diagnostics() {
		conds = append(conds, diagCondition{errno: d.Code, state: diagnosticState(d), message: d.Message})
		if d.State != "" {
			conds[len(conds)-1].state = d.State
		}
	}
	rowCount := sess.rowCount()
	eval := func(e query.Expression) (interface{}, error) { return e.Evaluate(nil) }
	return getDiagnostics(s, conds, rowCount, eval, func(target string, v interface{}) error {
		if !strings.HasPrefix(target, "@") {
			return fmt.Errorf("Undeclared variable: %s", target) //nolint:staticcheck // MySQL's message (1327)
		}
		sess.SetUserVariable(target[1:], v)
		return nil
	})
}

// diagnosticState is the SQLSTATE of a recorded condition whose error had
// none: warnings and notes are class 01, errors HY000.
func diagnosticState(d Diagnostic) string {
	if d.Level != "Error" {
		return "01000"
	}
	return "HY000"
}

// signalError builds the condition SIGNAL or RESIGNAL raises. base is the
// handler's condition for RESIGNAL (nil for SIGNAL); eval evaluates the
// SET items. A RESIGNAL without changes returns the original error, so
// outer handlers match it as before.
func signalError(s *query.SignalStmt, base *diagCondition, eval func(query.Expression) (interface{}, error)) (error, error) {
	if s.Resignal {
		if base == nil {
			return nil, fmt.Errorf("RESIGNAL when handler not active") //nolint:staticcheck // MySQL's message (1645)
		}
		if s.SQLState == "" && s.Message == nil && s.Errno == nil {
			return base.err, nil
		}
	}
	state := s.SQLState
	sig := &catalog.SignalError{SQLState: state}
	if state == "" { // RESIGNAL SET ...: the condition's SQLSTATE, number and text
		sig.SQLState, sig.Errno, sig.Message = base.state, uint16(base.errno), base.message // #nosec G115 -- MySQL error numbers fit
	} else {
		// A new SQLSTATE takes the class's default number and text.
		switch {
		case strings.HasPrefix(state, "01"):
			sig.Errno, sig.Message = 1642, "Unhandled user-defined warning condition"
		case strings.HasPrefix(state, "02"):
			sig.Errno, sig.Message = 1643, "Unhandled user-defined not found condition"
		default:
			sig.Errno, sig.Message = 1644, "Unhandled user-defined exception condition"
		}
	}
	if s.Message != nil {
		v, err := eval(s.Message)
		if err != nil {
			return nil, err
		}
		sig.Message = fmt.Sprint(v)
	}
	if s.Errno != nil {
		v, err := eval(s.Errno)
		if err != nil {
			return nil, err
		}
		n, ok := v.(int64)
		if !ok || n <= 0 || n >= 65536 {
			return nil, fmt.Errorf("Variable 'MYSQL_ERRNO' can't be set to the value of '%v'", catalog.ValueToStringKey(v)) //nolint:staticcheck // MySQL's message (1231)
		}
		sig.Errno = uint16(n)
	}
	return sig, nil
}

// raiseSignal returns the error a SIGNAL raises, or nil after recording
// a warning-class (01) condition as a warning, as MySQL does.
func raiseSignal(sig error) error {
	var se *catalog.SignalError
	if errors.As(sig, &se) && strings.HasPrefix(se.SQLState, "01") {
		catalog.NoteWarning(se)
		return nil
	}
	return sig
}

// executeSignal runs SIGNAL / RESIGNAL outside stored programs.
func (db *DB) executeSignal(s *query.SignalStmt) error {
	eval := func(e query.Expression) (interface{}, error) { return e.Evaluate(nil) }
	sig, err := signalError(s, nil, eval)
	if err != nil {
		return err
	}
	return raiseSignal(sig)
}
