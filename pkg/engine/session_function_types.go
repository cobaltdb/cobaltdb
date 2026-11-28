package engine

import (
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// sessionFunctionName is the session function e calls, or whose value the
// parser substituted for it (query.StringLiteral.Session, ...): DATABASE,
// CURRENT_USER, CONNECTION_ID, ..., "" for anything else.
func sessionFunctionName(e query.Expression) string {
	switch x := e.(type) {
	case *query.StringLiteral:
		return x.Session
	case *query.NumberLiteral:
		return x.Session
	case *query.NullLiteral:
		return x.Session
	case *query.FunctionCall:
		if len(x.Args) == 0 && !x.Distinct {
			return strings.ToUpper(x.Name)
		}
	}
	return ""
}

// sessionFunctionType is MySQL's type of a session function's result,
// whether it can be NULL, and ok when e is one: DATABASE() is
// VARCHAR(64), CURRENT_USER() VARCHAR(288), CONNECTION_ID() BIGINT
// UNSIGNED. Their values are substituted as literals at parse time, which
// typed DATABASE() as VARCHAR(3) NOT NULL for a database 'dfx'.
func sessionFunctionType(e query.Expression) (typ string, nullable bool, ok bool) {
	switch sessionFunctionName(e) {
	case "DATABASE", "SCHEMA":
		return "VARCHAR(64)", true, true
	case "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER":
		return "VARCHAR(288)", true, true
	case "CONNECTION_ID", "LAST_INSERT_ID":
		return "BIGINT UNSIGNED", false, true
	case "ROW_COUNT", "FOUND_ROWS":
		return "BIGINT", false, true
	case "VERSION":
		return "VARCHAR(" + strconv.Itoa(len(catalog.MySQLServerVersion)) + ")", false, true
	}
	return "", false, false
}
