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
