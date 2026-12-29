package catalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Trigger bodies declare handlers like stored procedures (DECLARE
// CONTINUE | EXIT HANDLER FOR ...): a statement's error goes to the
// innermost matching handler, CONTINUE goes on with the next statement
// and EXIT leaves the block that declared the handler. While a handler
// runs, its block's handlers are inactive, and what it raises (RESIGNAL,
// a failing statement) leaves that block before other handlers see it,
// as in MySQL and the engine's routineExec.

// errorCodeMapper maps engine errors to MySQL error numbers and SQLSTATEs
// (the protocol's mapping, registered through the engine).
var errorCodeMapper atomic.Pointer[func(error) (int, string)]

// SetErrorCodeMapper registers the mapping trigger handlers match with.
func SetErrorCodeMapper(f func(error) (int, string)) { errorCodeMapper.Store(&f) }

// ErrorCode is err's MySQL error number and SQLSTATE (0, "" unknown).
func ErrorCode(err error) (int, string) {
	var sig *SignalError
	if errors.As(err, &sig) {
		return int(sig.Errno), sig.SQLState
	}
	var dup *DuplicateKeyError
	if errors.As(err, &dup) {
		return 1062, "23000"
	}
	var fk *ForeignKeyError
	if errors.As(err, &fk) {
		return 1452, "23000"
	}
	if m := errorCodeMapper.Load(); m != nil {
		return (*m)(err)
	}
	return 0, ""
}

// triggerScope is one block of a trigger body: its handlers.
type triggerScope struct {
	handlers []*query.DeclareHandlerStmt
}

// triggerRaised is an error a running handler raised (see above).
type triggerRaised struct {
	err  error
	from *triggerScope
}

func (e *triggerRaised) Error() string { return e.err.Error() }
func (e *triggerRaised) Unwrap() error { return e.err }

// triggerExit unwinds to the block whose EXIT handler ran.
type triggerExit struct{ scope *triggerScope }

func (e *triggerExit) Error() string { return "EXIT handler" }

func triggerControl(err error) bool {
	switch err.(type) {
	case *fnLeave, *fnIterate, *fnReturn, *triggerExit:
		return true
	}
	return false
}

// triggerHandlerMatches reports whether h handles err.
func triggerHandlerMatches(h *query.DeclareHandlerStmt, err error) bool {
	errno, state := ErrorCode(err)
	for _, c := range h.Conditions {
		switch {
		case c == "SQLEXCEPTION":
			if !strings.HasPrefix(state, "01") && !strings.HasPrefix(state, "02") {
				return true
			}
		case c == "NOT FOUND":
			if strings.HasPrefix(state, "02") {
				return true
			}
		case strings.HasPrefix(c, "SQLSTATE:"):
			if state != "" && state == c[len("SQLSTATE:"):] {
				return true
			}
		case strings.HasPrefix(c, "ERRNO:"):
			if n, convErr := strconv.Atoi(c[len("ERRNO:"):]); convErr == nil && errno != 0 && n == errno {
				return true
			}
		}
	}
	return false
}

// errNoData is MySQL's NOT FOUND condition for SELECT ... INTO of no
// rows (1329): a NOT FOUND handler takes it, else the body goes on.
func errNoData() error {
	return &SignalError{SQLState: "02000", Errno: 1329, Message: "No data - zero rows fetched, selected, or processed"}
}

// handlerStack is the handler state of a running trigger or stored
// function body (see above).
type handlerStack struct {
	scopes   []*triggerScope
	running  []*triggerScope
	handling []error
}

func (h *handlerStack) push() *triggerScope {
	sc := &triggerScope{}
	h.scopes = append(h.scopes, sc)
	return sc
}

func (h *handlerStack) pop() { h.scopes = h.scopes[:len(h.scopes)-1] }

func (h *handlerStack) declare(d *query.DeclareHandlerStmt) {
	sc := h.scopes[len(h.scopes)-1]
	sc.handlers = append(sc.handlers, d)
}

// leave is what a block returns for err as it closes scope.
func (h *handlerStack) leave(err error, scope *triggerScope) error {
	if exit, ok := err.(*triggerExit); ok && exit.scope == scope {
		return nil // an EXIT handler declared in this block ran
	}
	if raised, ok := err.(*triggerRaised); ok && raised.from == scope {
		return raised.err
	}
	return err
}

// handlerFor finds the innermost active handler for err.
func (h *handlerStack) handlerFor(err error) (*query.DeclareHandlerStmt, *triggerScope) {
	limit := len(h.scopes)
	if raised, ok := err.(*triggerRaised); ok {
		for i, sc := range h.scopes {
			if sc == raised.from {
				limit = i
				break
			}
		}
		err = raised.err
	}
	for i := limit - 1; i >= 0; i-- {
		sc := h.scopes[i]
		if h.isRunning(sc) {
			continue
		}
		for _, d := range sc.handlers {
			if triggerHandlerMatches(d, err) {
				return d, sc
			}
		}
	}
	return nil, nil
}

func (h *handlerStack) isRunning(sc *triggerScope) bool {
	for _, r := range h.running {
		if r == sc {
			return true
		}
	}
	return false
}

// handle runs the handler for err with run, if there is one; it returns
// err unhandled, nil for a CONTINUE handler (or a NOT FOUND condition
// without one), or the EXIT unwinding.
func (h *handlerStack) handle(err error, run func(query.Statement) error) error {
	d, sc := h.handlerFor(err)
	if d == nil {
		var sig *SignalError
		if errors.As(err, &sig) && sig.Errno == 1329 && sig.SQLState == "02000" {
			return nil // no NOT FOUND handler: the body goes on (MySQL shows no warning)
		}
		return err
	}
	cause := err
	if raised, ok := err.(*triggerRaised); ok {
		cause = raised.err
	}
	h.handling = append(h.handling, cause)
	h.running = append(h.running, sc)
	herr := run(d.Body)
	h.running = h.running[:len(h.running)-1]
	h.handling = h.handling[:len(h.handling)-1]
	if herr != nil {
		if triggerControl(herr) {
			return herr
		}
		return &triggerRaised{err: herr, from: sc}
	}
	if d.Exit {
		return &triggerExit{scope: sc}
	}
	return nil
}

// signal builds SIGNAL's or RESIGNAL's condition (nil for a warning
// class one, which is recorded as a warning).
func (h *handlerStack) signal(s *query.SignalStmt, eval func(query.Expression) (interface{}, error)) error {
	var sig *SignalError
	if s.Resignal {
		if len(h.handling) == 0 {
			return errors.New("RESIGNAL when handler not active")
		}
		base := h.handling[len(h.handling)-1]
		if s.SQLState == "" && s.Message == nil && s.Errno == nil {
			return base
		}
		errno, state := ErrorCode(base)
		sig = &SignalError{SQLState: state, Errno: uint16(errno), Message: base.Error()} // #nosec G115 -- MySQL error numbers fit
	}
	if s.SQLState != "" {
		sig = &SignalError{SQLState: s.SQLState, Errno: 1644, Message: "Unhandled user-defined exception condition"}
		switch {
		case strings.HasPrefix(s.SQLState, "01"):
			sig.Errno, sig.Message = 1642, "Unhandled user-defined warning condition"
		case strings.HasPrefix(s.SQLState, "02"):
			sig.Errno, sig.Message = 1643, "Unhandled user-defined not found condition"
		}
	}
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
		n, ok := toInt(v)
		if !ok || n <= 0 || n >= 65536 {
			return fmt.Errorf("Variable 'MYSQL_ERRNO' can't be set to the value of '%v'", ValueToStringKey(v)) //nolint:staticcheck // MySQL's message (1231)
		}
		sig.Errno = uint16(n) // #nosec G115 -- range checked
	}
	if strings.HasPrefix(sig.SQLState, "01") {
		noteWarning(sig) // a warning-class condition does not fail
		return nil
	}
	return sig
}
