package catalog

import (
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Session user variables for trigger bodies. A statement's own @variables
// are replaced by their values when it is parsed, but a trigger body was
// parsed when it was created: its SET @v = ... and @v reads must reach the
// user variables of the session whose statement fires it, as in MySQL
// (CREATE TRIGGER ... FOR EACH ROW SET @sum = @sum + NEW.amount). The
// engine binds the session's store to the statement's goroutine
// (BindUserVariableStore); unbound, @v reads NULL and SET @v is dropped.

var userVariableStores sync.Map // goroutine id -> query.UserVariables

// BindUserVariableStore binds store to the calling goroutine for one
// statement. A nested binding keeps the outer one.
func BindUserVariableStore(store query.UserVariables) func() {
	if store == nil {
		return func() {}
	}
	gid := goroutineID()
	if _, bound := userVariableStores.Load(gid); bound {
		return func() {}
	}
	userVariableStores.Store(gid, store)
	return func() { userVariableStores.Delete(gid) }
}

// boundUserVariables is the user variable store of the calling goroutine's
// statement, or nil.
func boundUserVariables() query.UserVariables {
	if v, ok := userVariableStores.Load(goroutineID()); ok {
		return v.(query.UserVariables)
	}
	return nil
}

// userVariableName returns the name of a user variable reference (@v, not
// @@v) without its @.
func userVariableName(name string) (string, bool) {
	if !strings.HasPrefix(name, "@") || strings.HasPrefix(name, "@@") || len(name) < 2 {
		return "", false
	}
	return strings.Trim(name[1:], "`'\""), true
}

// SessionValues is implemented by a bound user variable store (the
// engine's session) that also keeps the values of the session functions
// ROW_COUNT(), LAST_INSERT_ID() and FOUND_ROWS() (name: "row_count",
// "last_insert_id", "found_rows").
type SessionValues interface {
	SessionValue(name string) (interface{}, bool)
}

// boundSessionValue is a session function's value for the calling
// goroutine's statement. Top-level statements get these values
// substituted when parsed; stored program bodies, parsed at CREATE, read
// them here (ROW_COUNT() after an UPDATE in a procedure body).
func boundSessionValue(name string) (interface{}, bool) {
	if sv, ok := boundUserVariables().(SessionValues); ok {
		return sv.SessionValue(name)
	}
	return nil, false
}

// sessionFunction is the handler of a niladic session function (DATABASE(),
// CURRENT_USER(), ...): the bound session's value of variable, else
// fallback (no session, as through the embedded API).
func sessionFunction(variable string, fallback interface{}) func([]interface{}) (interface{}, error) {
	return func([]interface{}) (interface{}, error) {
		if v, ok := boundSessionValue(variable); ok {
			return v, nil
		}
		return fallback, nil
	}
}
