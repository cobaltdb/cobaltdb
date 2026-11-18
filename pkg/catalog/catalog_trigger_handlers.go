package catalog

import (
	"errors"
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

// handlerFor finds the innermost active handler for err.
func (f *triggerFrame) handlerFor(err error) (*query.DeclareHandlerStmt, *triggerScope) {
	limit := len(f.scopes)
	if raised, ok := err.(*triggerRaised); ok {
		for i, sc := range f.scopes {
			if sc == raised.from {
				limit = i
				break
			}
		}
		err = raised.err
	}
	for i := limit - 1; i >= 0; i-- {
		sc := f.scopes[i]
		if f.isRunning(sc) {
			continue
		}
		for _, h := range sc.handlers {
			if triggerHandlerMatches(h, err) {
				return h, sc
			}
		}
	}
	return nil, nil
}

func (f *triggerFrame) isRunning(sc *triggerScope) bool {
	for _, r := range f.running {
		if r == sc {
			return true
		}
	}
	return false
}

// handle runs the handler for err, if any; it returns err unhandled, nil
// for a CONTINUE handler, or the EXIT unwinding.
func (f *triggerFrame) handle(err error) error {
	h, sc := f.handlerFor(err)
	if h == nil {
		return err
	}
	cause := err
	if raised, ok := err.(*triggerRaised); ok {
		cause = raised.err
	}
	f.handling = append(f.handling, cause)
	f.running = append(f.running, sc)
	herr := f.run(h.Body)
	f.running = f.running[:len(f.running)-1]
	f.handling = f.handling[:len(f.handling)-1]
	if herr != nil {
		if triggerControl(herr) {
			return herr
		}
		return &triggerRaised{err: herr, from: sc}
	}
	if h.Exit {
		return &triggerExit{scope: sc}
	}
	return nil
}

// resignal raises the handler's condition again, changed by s's items.
func (f *triggerFrame) resignal(s *query.SignalStmt) error {
	if len(f.handling) == 0 {
		return errors.New("RESIGNAL when handler not active")
	}
	base := f.handling[len(f.handling)-1]
	if s.SQLState == "" && s.Message == nil && s.Errno == nil {
		return base
	}
	errno, state := ErrorCode(base)
	sig := &SignalError{SQLState: state, Errno: uint16(errno), Message: base.Error()} // #nosec G115 -- MySQL error numbers fit
	if s.SQLState != "" {
		sig.SQLState, sig.Errno, sig.Message = s.SQLState, 1644, "Unhandled user-defined exception condition"
	}
	if s.Message != nil {
		v, err := f.eval(s.Message)
		if err != nil {
			return err
		}
		sig.Message = ValueToStringKey(v)
	}
	if s.Errno != nil {
		v, err := f.eval(s.Errno)
		if err != nil {
			return err
		}
		if n, ok := toInt(v); ok && n > 0 && n < 65536 {
			sig.Errno = uint16(n) // #nosec G115 -- range checked
		}
	}
	return sig
}
