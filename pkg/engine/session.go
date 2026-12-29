package engine

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/charset"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Session holds the per-connection settings that SET changes, like MySQL
// session variables. The MySQL protocol server keeps one per connection
// (WithSession); without a session, SET statements are accepted and have no
// effect, as before.
type Session struct {
	// statusOnce makes status, the session's statement counters
	// (statementCounters).
	statusOnce sync.Once
	status     *sessionStatus

	mu sync.Mutex
	// handlers are the session's open HANDLERs by lower-case name
	// (handler.go).
	handlers map[string]*tableHandler
	// xa is the session's XA branch before XA PREPARE (xa.go).
	xa               *xaBranch
	foreignKeyChecks bool
	autocommitOff    bool   // SET autocommit = 0
	nextTxnReadOnly  *bool  // SET TRANSACTION READ ONLY|WRITE until the next transaction ends (session_txn_mode.go)
	release          bool   // COMMIT/ROLLBACK RELEASE: close the connection after the answer (TakeRelease)
	nextTxnIsolation string // SET TRANSACTION ISOLATION LEVEL ... until the next transaction ends (session_txn_mode.go)
	safeUpdates      bool   // SET sql_safe_updates = 1 (safe_updates.go)
	selectLimit      int64  // SET sql_select_limit = n; 0 = unlimited (the default)
	// doubleQuotedStrings reads "text" as a string (MySQL's default
	// sql_mode); SET sql_mode with ANSI_QUOTES makes it an identifier.
	doubleQuotedStrings bool
	// sequentialUpdateSet: a single-table UPDATE assigns its SET items
	// left to right (MySQL); set by the MySQL protocol server.
	sequentialUpdateSet bool
	ansiQuotes          bool // sql_mode has ANSI_QUOTES
	pipesAsConcat       bool // sql_mode has PIPES_AS_CONCAT (or ANSI)
	noAutoValueOnZero   bool // sql_mode has NO_AUTO_VALUE_ON_ZERO
	noBackslashEscapes  bool // sql_mode has NO_BACKSLASH_ESCAPES
	modeFlags           catalog.SQLModeFlags
	nonStrict           bool // sql_mode was set without STRICT_TRANS_TABLES/STRICT_ALL_TABLES
	userVars            map[string]interface{}
	// userVarScales holds the DECIMAL scale of user variables set from a
	// DECIMAL value (SET @v = 7.50, an OUT DECIMAL(10,2) parameter);
	// statements read them with it (variable).
	userVarScales  map[string]int
	userVarDoubles map[string]bool // user variables holding a DOUBLE (SET @f = 1e3)
	mysqlExplain   bool            // EXPLAIN in MySQL's traditional format (SetMySQLExplain)
	// groupByChecks: the session enforces ONLY_FULL_GROUP_BY when its
	// sql_mode has it (SetOnlyFullGroupByChecks).
	groupByChecks bool
	// legacyRoutineGrouping: a procedure created without a stored
	// sql_mode is running, so its statements are not checked for
	// ONLY_FULL_GROUP_BY (enterRoutineSQLMode; saved and restored with
	// the sql_mode by saveSQLMode).
	legacyRoutineGrouping bool
	systemVars            map[string]interface{}
	prepared              map[string]string // PREPARE name -> statement text
	tableFilter           func(table string) bool
	processList           func() [][]interface{} // information_schema.PROCESSLIST rows (SetProcessList)
	connectAttrs          func() [][]interface{} // performance_schema.session_connect_attrs rows
	accountConnectAttrs   func() [][]interface{} // performance_schema.session_account_connect_attrs rows
	// changedRows: ROW_COUNT() reports an UPDATE's changed rows, not its
	// matched rows (a MySQL client without CLIENT_FOUND_ROWS).
	changedRows bool
	// id names the session's temporary tables (temp_tables.go); assigned
	// with the first one.
	id         uint64
	tempTables map[string]string // lower-case name -> catalog name
	// clientCharset and resultsCharset are character_set_client and
	// character_set_results (session_charset.go); "" is the default.
	clientCharset, resultsCharset string
	// resultsCollation is the collation character_set_results was set
	// with (the handshake's, SET NAMES cs COLLATE c); "" is the set's
	// default collation (ResultsCollationID).
	resultsCollation string
	// clientCodec/resultsCodec are their converters (nil: UTF-8 or
	// binary), read by the protocol per statement without the mutex.
	clientCodec, resultsCodec atomic.Pointer[charset.Codec]
	// diag and diagCount are the last statement's conditions and their
	// number (diagnostics.go).
	diag      []Diagnostic
	diagCount int
	diagRead  bool // the last statement read them (WarningCount)
	// failedDiag are the conditions a failing statement raised before its
	// error, which RecordError keeps ahead of it (failedCount counts them).
	failedDiag  []Diagnostic
	failedCount int
}

// SetReportChangedRows makes ROW_COUNT() report the rows an UPDATE
// changed instead of the rows it matched, as MySQL does for clients that
// do not set CLIENT_FOUND_ROWS.
func (s *Session) SetReportChangedRows(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changedRows = on
}

// NewSession returns a session with the default settings.
func NewSession() *Session {
	s := &Session{foreignKeyChecks: true}
	if mode := catalog.ServerSQLMode(); mode != catalog.DefaultSQLMode {
		s.setSwitchLocked("SQL_MODE", mode) // the server's sql_mode (SetServerSQLMode)
	}
	// The server's transaction characteristics (SET GLOBAL, the server's
	// configuration), as of the session's start.
	// SET GLOBAL afterwards leaves the session's alone.
	iso := catalog.ServerTransactionIsolation()
	s.setSwitchLocked("TRANSACTION_ISOLATION", iso)
	readOnly := int64(0)
	if catalog.ServerTransactionReadOnly() {
		readOnly = 1
	}
	s.setSwitchLocked("TRANSACTION_READ_ONLY", readOnly)
	return s
}

type sessionKey struct{}

// WithSession attaches s to ctx; statements run with the returned context
// read and change s.
func WithSession(ctx context.Context, s *Session) context.Context {
	return context.WithValue(ctx, sessionKey{}, s)
}

func sessionFrom(ctx context.Context) *Session {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(sessionKey{}).(*Session)
	return s
}

// ForeignKeyChecks reports whether foreign keys are enforced (MySQL
// FOREIGN_KEY_CHECKS, default on).
func (s *Session) ForeignKeyChecks() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.foreignKeyChecks
}

// applySet applies the assignments of a SET statement (the parser keeps its
// text as Variable and Value). It understands what mysqldump writes:
// SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0
// and SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS. User variables hold
// the values of such assignments; other system variables are ignored.
func (s *Session) applySet(variable, value string) {
	text := strings.ReplaceAll(variable, " ", "")
	if value != "" {
		text += "=" + value
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if value == "" && s.charsetStatementLocked(variable) {
		return
	}
	for _, assign := range strings.Split(text, ",") {
		lhs, rhs, ok := strings.Cut(assign, "=")
		if !ok {
			continue
		}
		lhs = strings.ReplaceAll(lhs, " ", "")
		val := s.resolveLocked(rhs)
		if strings.HasPrefix(lhs, "@") && !strings.HasPrefix(lhs, "@@") {
			if s.userVars == nil {
				s.userVars = make(map[string]interface{})
			}
			s.userVars[strings.ToUpper(lhs[1:])] = val
			delete(s.userVarScales, strings.ToUpper(lhs[1:]))
			continue
		}
		s.setSwitchLocked(systemVarName(lhs), val)
	}
}

// SetDoubleQuotedStrings makes the session read "text" as a string
// literal, as MySQL does unless sql_mode has ANSI_QUOTES. The MySQL
// protocol server turns it on; the engine API reads "text" as an
// identifier (SQL standard).
func (s *Session) SetDoubleQuotedStrings(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doubleQuotedStrings = on
}

// SetSequentialUpdateSet makes the session's single-table UPDATEs (and ON
// DUPLICATE KEY UPDATE) assign their SET items left to right, each reading
// the values assigned before it, as MySQL does (SET a = a + 1, b = a gives
// b the new a; SET a = b, b = a does not swap). The MySQL protocol server
// turns it on; the engine API keeps the SQL standard's rule (every item
// reads the row as it was).
func (s *Session) SetSequentialUpdateSet(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequentialUpdateSet = on
}

// SetMySQLExplain makes EXPLAIN answer with MySQL's traditional columns
// (id, select_type, table, ..., Extra), as MySQL tools parse it; the MySQL
// protocol server turns it on, the engine API keeps the plan tree.
func (s *Session) SetMySQLExplain(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mysqlExplain = on
}

// SetOnlyFullGroupByChecks makes the session enforce ONLY_FULL_GROUP_BY
// while its sql_mode has it (MySQL 8.4's default does): grouped queries
// naming a column neither grouped nor functionally dependent on the grouped
// columns fail with MySQL's 1055/1140 (catalog_group_check.go). The MySQL
// protocol server turns it on; the engine API keeps relaxed grouping.
func (s *Session) SetOnlyFullGroupByChecks(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groupByChecks = on
}

func (s *Session) explainIsMySQL() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mysqlExplain
}

func (s *Session) updateSetIsSequential() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sequentialUpdateSet
}

// keepsZeroAutoIncrement reports whether sql_mode has
// NO_AUTO_VALUE_ON_ZERO.
func (s *Session) keepsZeroAutoIncrement() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.noAutoValueOnZero
}

// strictWrites reports whether sql_mode makes writes strict (the default,
// STRICT_TRANS_TABLES); see catalog.BindLenientWrites.
func (s *Session) strictWrites() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.nonStrict
}

// doubleQuotesAreStrings reports whether "text" is a string literal in
// this session.
func (s *Session) doubleQuotesAreStrings() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doubleQuotedStrings && !s.ansiQuotes
}

// pipesAreOr reports whether the session reads || as logical OR: a MySQL
// session (the server sets SetDoubleQuotedStrings) whose sql_mode has no
// PIPES_AS_CONCAT. WHERE a = 1 || b = 2 concatenated the two conditions,
// a true string for every row.
// NoBackslashEscapes reports sql_mode NO_BACKSLASH_ESCAPES: string
// literals read backslashes as themselves, and the MySQL protocol tells
// clients so (SERVER_STATUS_NO_BACKSLASH_ESCAPES), which then escape
// quotes by doubling them.
func (s *Session) NoBackslashEscapes() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.noBackslashEscapes
}

func (s *Session) pipesAreOr() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doubleQuotedStrings && !s.pipesAsConcat
}

// setSwitchLocked applies an assignment to FOREIGN_KEY_CHECKS, AUTOCOMMIT
// or SQL_MODE; other names are ignored. An unknown value (an unset user
// variable) restores the default (on) rather than turning either switch
// off.
func (s *Session) setSwitchLocked(name string, v interface{}) {
	if s.setCharsetVariableLocked(name, v) {
		return
	}
	if name == "TIMESTAMP" {
		// SET timestamp = n fixes the session's clock; DEFAULT or 0
		// releases it.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if f, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(v)), 64); err == nil && f > 0 {
			s.systemVars["TIMESTAMP"] = f
		} else {
			delete(s.systemVars, "TIMESTAMP")
		}
		return
	}
	if name == "TIME_ZONE" {
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if strings.EqualFold(fmt.Sprint(v), "DEFAULT") {
			delete(s.systemVars, "TIME_ZONE") // the server's zone
			return
		}
		s.systemVars["TIME_ZONE"] = fmt.Sprint(v)
		return
	}
	if name == "SQL_MODE" {
		mode := ""
		if v != nil {
			mode = strings.ToUpper(fmt.Sprint(v))
		}
		if mode == "DEFAULT" {
			if server := catalog.ServerSQLMode(); server != catalog.DefaultSQLMode {
				mode = server // the server's sql_mode (SetServerSQLMode)
			} else {
				// MySQL 8.4's default (strict): systemVariableValue's.
				s.ansiQuotes, s.noAutoValueOnZero, s.pipesAsConcat, s.nonStrict = false, false, false, false
				s.noBackslashEscapes = false
				s.modeFlags = catalog.SQLModeFlags{}
				delete(s.systemVars, "SQL_MODE")
				return
			}
		}
		s.ansiQuotes, s.noAutoValueOnZero, s.pipesAsConcat = false, false, false
		s.noBackslashEscapes = false
		s.modeFlags = catalog.SQLModeFlags{NoDivisionByZeroCheck: true}
		strict := false
		for _, m := range strings.Split(mode, ",") {
			switch m = strings.TrimSpace(m); m {
			case "ANSI_QUOTES":
				s.ansiQuotes = true
			case "ANSI":
				s.ansiQuotes, s.pipesAsConcat = true, true
			case "PIPES_AS_CONCAT":
				s.pipesAsConcat = true
			case "NO_AUTO_VALUE_ON_ZERO":
				s.noAutoValueOnZero = true
			case "NO_BACKSLASH_ESCAPES":
				s.noBackslashEscapes = true
			case "NO_UNSIGNED_SUBTRACTION":
				s.modeFlags.NoUnsignedSubtraction = true
			case "TIME_TRUNCATE_FRACTIONAL":
				s.modeFlags.TimeTruncateFractional = true
			case "ALLOW_INVALID_DATES":
				s.modeFlags.AllowInvalidDates = true
			case "HIGH_NOT_PRECEDENCE":
				s.modeFlags.HighNotPrecedence = true
			case "REAL_AS_FLOAT":
				s.modeFlags.RealAsFloat = true
			case "ERROR_FOR_DIVISION_BY_ZERO":
				s.modeFlags.NoDivisionByZeroCheck = false
			case "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES":
				strict = true
			case "TRADITIONAL":
				strict, s.modeFlags.NoDivisionByZeroCheck = true, false
			}
		}
		s.nonStrict = !strict
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		s.systemVars["SQL_MODE"] = mode
		return
	}
	off := false
	switch strings.ToUpper(fmt.Sprint(v)) {
	case "0", "OFF", "FALSE":
		off = true
	}
	switch name {
	case "FOREIGN_KEY_CHECKS":
		s.foreignKeyChecks = !off
	case "AUTOCOMMIT":
		s.autocommitOff = off
	case "SQL_SELECT_LIMIT":
		// The most rows a top-level SELECT without LIMIT returns; DEFAULT
		// (or a value past int64) is unlimited.
		s.selectLimit = 0
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 0 && n < math.MaxInt64 {
			s.selectLimit = n
			if n == 0 {
				s.selectLimit = -1 // LIMIT 0
			}
		}
	case "INNODB_LOCK_WAIT_TIMEOUT":
		// Seconds a statement waits for a row lock (lockWaitContext);
		// DEFAULT restores the server's.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 1 {
			s.systemVars[name] = n
		} else {
			delete(s.systemVars, name)
		}
	case "COLLATION_CONNECTION":
		// The collation literal-only comparisons use (connectionCollation);
		// DEFAULT restores the server's.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if c := normalizeCollationName(fmt.Sprint(v)); c != "" && v != nil {
			s.systemVars[name] = c
		} else {
			delete(s.systemVars, name)
		}
	case "GROUP_CONCAT_MAX_LEN", "MAX_EXECUTION_TIME":
		// GROUP_CONCAT's result limit (groupConcatMaxLen, MySQL clamps
		// it to at least 4) and a SELECT's time limit in ms
		// (maxExecutionTime); DEFAULT restores the server's.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 0 {
			if name == "GROUP_CONCAT_MAX_LEN" && n < 4 {
				n = 4
			}
			s.systemVars[name] = n
		} else {
			delete(s.systemVars, name)
		}
	case "CTE_MAX_RECURSION_DEPTH":
		// A recursive CTE's iteration limit (cteMaxRecursionDepth);
		// DEFAULT restores 1000.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 0 {
			s.systemVars[name] = n
		} else {
			delete(s.systemVars, name)
		}
	case "SQL_SAFE_UPDATES":
		// Off by default: DEFAULT, 0 and OFF turn it off.
		switch strings.ToUpper(fmt.Sprint(v)) {
		case "1", "ON", "TRUE":
			s.safeUpdates = true
		default:
			s.safeUpdates = false
		}
	default:
		// Any other session variable keeps the value set, so @@x reads it
		// back (SET SESSION wait_timeout = 600, unique_checks = 0 read as
		// the defaults); ON/OFF are 1/0 as MySQL shows switches through
		// @@x, and DEFAULT restores the server's value.
		if s.systemVars == nil {
			s.systemVars = make(map[string]interface{})
		}
		switch strings.ToUpper(fmt.Sprint(v)) {
		case "DEFAULT":
			delete(s.systemVars, name)
			return
		case "ON", "TRUE":
			v = int64(1)
		case "OFF", "FALSE":
			v = int64(0)
		}
		if v == nil {
			delete(s.systemVars, name)
			return
		}
		s.systemVars[name] = v
	}
}

// globalScope reports a SET target of GLOBAL or PERSIST scope (SET GLOBAL
// x, @@GLOBAL.x, SET PERSIST x, PERSIST_ONLY).
func globalScope(name string) bool {
	switch variableScope(name) {
	case "GLOBAL", "PERSIST", "PERSIST_ONLY":
		return true
	}
	return false
}

// variableScope is the scope a SET assignment's name is written with:
// GLOBAL, PERSIST, PERSIST_ONLY, SESSION, LOCAL, or "" for none. The
// scope word must be followed by '.' or a space, so
// global_connection_memory_limit names a variable.
func variableScope(name string) string {
	n := strings.ToUpper(strings.TrimPrefix(strings.TrimSpace(name), "@@"))
	for _, p := range []string{"PERSIST_ONLY", "PERSIST", "GLOBAL", "SESSION", "LOCAL"} {
		if len(n) > len(p) && strings.HasPrefix(n, p) && (n[len(p)] == '.' || n[len(p)] == ' ') {
			return p
		}
	}
	return ""
}

// Autocommit reports whether each statement commits on its own (MySQL
// autocommit, default on). With it off, a write starts a transaction that
// lasts until COMMIT or ROLLBACK.
func (s *Session) Autocommit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.autocommitOff
}

// resolveLocked evaluates the right side of an assignment: @@system and
// @user variables, NULL, numbers, otherwise the text with quotes removed.
func (s *Session) resolveLocked(text string) interface{} {
	text = strings.TrimSpace(text)
	rhs := strings.ReplaceAll(text, " ", "") // tokens are joined by spaces
	switch {
	case strings.HasPrefix(rhs, "@@"):
		if v, ok := s.systemVariableLocked(rhs); ok {
			return v
		}
		return nil
	case strings.HasPrefix(rhs, "@"):
		return s.userVars[strings.ToUpper(rhs[1:])]
	case strings.EqualFold(rhs, "NULL"):
		return nil
	}
	if n, err := strconv.ParseInt(rhs, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(rhs, 64); err == nil {
		return f
	}
	return strings.Trim(text, `'"`)
}

// SetSystemVariable makes @@name (any scope prefix) return value in this
// session, e.g. the server's version string.
func (s *Session) SetSystemVariable(name string, value interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars[systemVarName(name)] = value
}

// SystemVariable returns the session's current value for system variable name.
func (s *Session) SystemVariable(name string) (interface{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.systemVariableLocked(name)
}

func (s *Session) systemVariableLocked(name string) (interface{}, bool) {
	if up := strings.ToUpper(strings.TrimPrefix(name, "@@")); strings.HasPrefix(up, "GLOBAL.") || strings.HasPrefix(up, "GLOBAL ") {
		// @@GLOBAL.x is the server's value, not the session's: SET SESSION
		// sql_mode = @@GLOBAL.sql_mode restores a session's default.
		return nil, false
	}
	n := systemVarName(name)
	switch n {
	case "TX_ISOLATION":
		n = "TRANSACTION_ISOLATION" // the names MySQL 5.7 used
	case "TX_READ_ONLY":
		n = "TRANSACTION_READ_ONLY"
	case "IDENTITY":
		n = "LAST_INSERT_ID" // MySQL's synonym
	case "PSEUDO_THREAD_ID":
		if _, set := s.systemVars[n]; !set {
			n = "CONNECTION_ID" // the connection's id unless set
		}
	}
	if n == "SQL_SELECT_LIMIT" {
		switch {
		case s.selectLimit > 0:
			return s.selectLimit, true
		case s.selectLimit < 0:
			return int64(0), true
		}
		return uint64(math.MaxUint64), true
	}
	if n == "FOREIGN_KEY_CHECKS" || n == "AUTOCOMMIT" || n == "SQL_SAFE_UPDATES" {
		if (n == "FOREIGN_KEY_CHECKS" && s.foreignKeyChecks) || (n == "AUTOCOMMIT" && !s.autocommitOff) || (n == "SQL_SAFE_UPDATES" && s.safeUpdates) {
			return int64(1), true
		}
		return int64(0), true
	}
	v, ok := s.systemVars[n]
	return v, ok
}

// hasVariables reports whether statements need the session's variables
// substituted (parseWithSession).
func (s *Session) hasVariables() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.userVars) > 0 || len(s.systemVars) > 0 || !s.foreignKeyChecks || s.autocommitOff || s.safeUpdates || s.selectLimit != 0
}

// variable returns the value of @name or @@name in this session; an
// unset user variable is NULL (ok), an unset system variable is not
// known here (the server default applies).
func (s *Session) variable(name string) (interface{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasPrefix(name, "@@") {
		return s.systemVariableLocked(name)
	}
	v, ok := s.userVars[strings.ToUpper(strings.TrimPrefix(name, "@"))]
	return v, ok
}

// parseVariable is variable for the parser's substitution of @v
// (ParseOptions.Variables): a user variable set from a DECIMAL becomes a
// query.ScaledNumber, a literal written with its scale, so SELECT @v
// prints 7.50. Other readers (EXECUTE ... USING, PREPARE FROM @v) take
// variable's plain value: the wrapper reached them as a value and
// arithmetic on it failed ("cannot add non-numeric values").
func (s *Session) parseVariable(name string) (interface{}, bool) {
	if strings.HasPrefix(name, "@@") && catalog.VariableReadScopeError(name) != nil {
		// Left to the catalog, which refuses the scope (1238).
		return nil, false
	}
	v, ok := s.variable(name)
	if !ok || strings.HasPrefix(name, "@@") {
		return v, ok
	}
	s.mu.Lock()
	scale, scaled := s.userVarScales[strings.ToUpper(strings.TrimPrefix(name, "@"))]
	double := s.userVarDoubles[strings.ToUpper(strings.TrimPrefix(name, "@"))]
	s.mu.Unlock()
	if f, isFloat := v.(float64); isFloat && double {
		// Written with an exponent, so the statement reads a DOUBLE.
		return query.ScaledNumber{Value: f, Text: strconv.FormatFloat(f, 'e', -1, 64)}, true
	}
	if scaled {
		if f, isNum := scaledVariableNumber(v); isNum {
			if text, ok := query.FormatDecimalText(strconv.FormatFloat(f, 'f', -1, 64), scale); ok {
				return query.ScaledNumber{Value: f, Text: text}, true
			}
		}
	}
	return v, ok
}

// scaledVariableNumber is v as a float when it is a number a DECIMAL
// scale can apply to.
func scaledVariableNumber(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	}
	return 0, false
}

// SessionValue is the value of a session function (catalog.SessionValues):
// "row_count", "last_insert_id" or "found_rows".
func (s *Session) SessionValue(name string) (interface{}, bool) {
	return s.variable("@@" + name)
}

// UserVariable returns user variable name (without the @), NULL when
// unset; with SetUserVariable it is the query.UserVariables a statement
// assigning variables (SELECT @n := ...) uses.
func (s *Session) UserVariable(name string) interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userVars[strings.ToUpper(name)]
}

// SetUserVariable sets user variable name (without the @).
func (s *Session) SetUserVariable(name string, v interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.userVars == nil {
		s.userVars = make(map[string]interface{})
	}
	s.userVars[strings.ToUpper(name)] = v
	delete(s.userVarScales, strings.ToUpper(name))
	delete(s.userVarDoubles, strings.ToUpper(name))
}

// SetUserVariableScaled sets user variable name (without the @) to a
// DECIMAL value of the given scale (scale < 0: none).
func (s *Session) SetUserVariableScaled(name string, v interface{}, scale int) {
	s.SetUserVariable(name, v)
	if scale < 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.userVarScales == nil {
		s.userVarScales = make(map[string]int)
	}
	s.userVarScales[strings.ToUpper(name)] = scale
}

// systemVarName normalizes @@SESSION.x, @@GLOBAL.x, SESSION x, @@x and x
// to X.
func systemVarName(name string) string {
	n := strings.ToUpper(strings.TrimPrefix(name, "@@"))
	for _, p := range []string{"SESSION.", "LOCAL.", "GLOBAL.", "PERSIST_ONLY.", "PERSIST.", "SESSION", "LOCAL", "GLOBAL", "PERSIST_ONLY", "PERSIST"} {
		// A scope written without a separator ("SESSIONx" once spaces are
		// removed) is no scope of a name that goes on with '_':
		// SESSION_TRACK_GTIDS and LOCAL_INFILE are names.
		if strings.HasPrefix(n, p) && len(n) > len(p) && n[len(p)] != '_' {
			n = n[len(p):]
			break
		}
	}
	return n
}

// setAssignmentValue evaluates the right side of a SET assignment. A bare
// word assigned to a system variable (SET autocommit = ON) is its text.
// args are the statement's parameters: a prepared `SET time_zone = ?`
// (OpenEMR) failed with "placeholder index out of range" without them.
// The scale is the value's DECIMAL scale (SET @v = 7.50 is 2), -1 for
// other values.
func (db *DB) setAssignmentValue(ctx context.Context, a *query.SetAssignment, args []interface{}) (interface{}, int, error) {
	if id, ok := a.Value.(*query.Identifier); ok && !isUserVariable(a.Name) && !strings.HasPrefix(id.Name, "@") {
		// A word assigned to a system variable is its text, @@-prefixed
		// names too (SET @@autocommit = OFF was an unknown column OFF).
		return id.Name, -1, nil
	}
	if _, isDefault := a.Value.(*query.DefaultExpr); isDefault && !isUserVariable(a.Name) {
		// SET sql_mode = DEFAULT restores the server's value; evaluated,
		// DEFAULT was NULL, which left sql_mode empty (non-strict).
		return "DEFAULT", -1, nil
	}
	if n := systemVarName(strings.ReplaceAll(a.Name, " ", "")); !isUserVariable(a.Name) && n != "FOREIGN_KEY_CHECKS" && n != "AUTOCOMMIT" && n != "SQL_SAFE_UPDATES" && n != "SQL_SELECT_LIMIT" && n != "SQL_MODE" && n != "TIME_ZONE" && n != "TIMESTAMP" &&
		n != "CHARACTER_SET_CLIENT" && n != "CHARACTER_SET_RESULTS" && n != "CTE_MAX_RECURSION_DEPTH" &&
		n != "INNODB_LOCK_WAIT_TIMEOUT" && n != "GROUP_CONCAT_MAX_LEN" && n != "MAX_EXECUTION_TIME" && n != "COLLATION_CONNECTION" &&
		transactionVariable(a.Name) == "" &&
		globalScope(a.Name) {
		return nil, -1, nil // SET GLOBAL / PERSIST: no effect on the session
	}
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: []query.Expression{a.Value}}, args)
	if err != nil {
		return nil, -1, err
	}
	defer rows.Close()
	var v interface{}
	if rows.Next() {
		if err := rows.Scan(&v); err != nil {
			return nil, -1, err
		}
	}
	scale := -1
	if len(rows.declTypes) > 0 {
		if s, ok := decimalTypeScale(rows.declTypes[0]); ok {
			scale = s
			if f, isFloat := v.(float64); isFloat && isUserVariable(a.Name) {
				// The variable keeps the decimal value whole: a quotient's
				// nine-digit words past its shown scale (SET @q = 1/7 is
				// 0.142857142, AVG of an INT 2.333333333, as in MySQL).
				text := strconv.FormatFloat(f, 'f', -1, 64)
				if dot := strings.IndexByte(text, '.'); dot >= 0 {
					if digits := len(text) - dot - 1; digits > s && digits <= s+9 && digits <= 30 {
						scale = digits
					}
				}
			}
		}
	}
	if _, isFloat := v.(float64); isFloat && scale < 0 && isUserVariable(a.Name) {
		// A DOUBLE value keeps its type in the variable: SET @f = 1e3
		// then @f / 3 is 333.3333333333333, as in MySQL (it was read back
		// as the integer 1000, a DECIMAL division giving 333.3333).
		decl := ""
		if len(rows.declTypes) > 0 {
			decl = strings.ToUpper(rows.declTypes[0])
		}
		if strings.HasPrefix(decl, "DOUBLE") || strings.HasPrefix(decl, "FLOAT") || query.ApproximateExpr(a.Value, nil) {
			scale = doubleVariableScale
		}
	}
	return v, scale, nil
}

// doubleVariableScale marks a DOUBLE user variable in the scale returned
// by setAssignmentValue.
const doubleVariableScale = -2

func isUserVariable(name string) bool {
	return strings.HasPrefix(name, "@") && !strings.HasPrefix(name, "@@")
}

// assign stores the value of one SET assignment: a user variable,
// FOREIGN_KEY_CHECKS or AUTOCOMMIT (other system variables are ignored).
func (s *Session) assign(name string, v interface{}, scale int) {
	if isUserVariable(name) && scale == doubleVariableScale {
		s.SetUserVariable(name[1:], v)
		s.mu.Lock()
		if s.userVarDoubles == nil {
			s.userVarDoubles = make(map[string]bool)
		}
		s.userVarDoubles[strings.ToUpper(name[1:])] = true
		s.mu.Unlock()
		return
	}
	if isUserVariable(name) && scale >= 0 {
		s.SetUserVariableScaled(name[1:], v, scale)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if isUserVariable(name) {
		if s.userVars == nil {
			s.userVars = make(map[string]interface{})
		}
		s.userVars[strings.ToUpper(name[1:])] = v
		delete(s.userVarScales, strings.ToUpper(name[1:]))
		return
	}
	s.setSwitchLocked(systemVarName(strings.ReplaceAll(name, " ", "")), v)
}

// recordResult keeps what LAST_INSERT_ID() and ROW_COUNT() report for the
// session: the last generated id (unchanged by statements that generate
// none, as in MySQL) and the rows changed by the last DML statement.
func (s *Session) recordResult(stmt query.Statement, r Result) {
	if _, ok := stmt.(*query.ExecutePreparedStmt); ok {
		return // recorded for the statement it ran
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	switch stmt.(type) {
	case *query.CallProcedureStmt:
		// ROW_COUNT() keeps the body's last statement's count.
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt, *query.LoadDataStmt:
		s.systemVars["ROW_COUNT"] = r.RowsAffected
		if s.changedRows {
			s.systemVars["ROW_COUNT"] = r.ChangedRows()
		}
	default:
		s.systemVars["ROW_COUNT"] = int64(0) // DDL, SET, ...: 0, as in MySQL
	}
	if r.LastInsertID > 0 {
		s.systemVars["LAST_INSERT_ID"] = r.LastInsertID
	}
}

// lastRowCount is ROW_COUNT(): the last statement's row count.
func (s *Session) lastRowCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, _ := s.systemVars["ROW_COUNT"].(int64)
	return n
}

// recordSelectInto records SELECT ... INTO's row count (the rows it
// assigned: 1, or 0 with NOT FOUND), which ROW_COUNT() reads after it.
func (s *Session) recordSelectInto(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["ROW_COUNT"] = n
}

// recordRowsReturned records a statement that returned rows (SELECT,
// UNION, SHOW, ...): ROW_COUNT() is -1 after it, as in MySQL.
func (s *Session) recordRowsReturned() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["ROW_COUNT"] = int64(-1)
}

// SetTableFilter limits the tables and views information_schema (and so
// SHOW TABLES, SHOW TABLE STATUS, ...) lists to those visible reports
// true for; nil lists every table. Servers pass the connected user's
// privileges.
func (s *Session) SetTableFilter(visible func(table string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tableFilter = visible
}

// SetProcessList sets the source of information_schema.PROCESSLIST's rows
// for this session (the connections its user may see); servers set it.
func (s *Session) SetProcessList(rows func() [][]interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processList = rows
}

func (s *Session) processRows() func() [][]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.processList
}

// SetConnectAttrs sets the sources for performance_schema.session_connect_attrs
// and performance_schema.session_account_connect_attrs.
func (s *Session) SetConnectAttrs(all, account func() [][]interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connectAttrs = all
	s.accountConnectAttrs = account
}

func (s *Session) connectAttrRows() func() [][]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connectAttrs
}

func (s *Session) accountConnectAttrRows() func() [][]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accountConnectAttrs
}

func (s *Session) tableVisibility() func(table string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tableFilter
}

// recordFoundRows keeps what FOUND_ROWS() reports: the row count of the
// last SELECT (without its LIMIT when it had SQL_CALC_FOUND_ROWS).
func (s *Session) recordFoundRows(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["FOUND_ROWS"] = n
}

// Database returns the session's current database (USE, or the one the
// client connected with); "" when none was chosen.
func (s *Session) Database() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	name, _ := s.systemVars["DATABASE"].(string)
	return name
}

// sqlSelectLimit is the session's sql_select_limit: the most rows a
// top-level SELECT without its own LIMIT returns (ok false: no limit).
func (s *Session) sqlSelectLimit() (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.selectLimit > 0:
		return int(s.selectLimit), true
	case s.selectLimit < 0:
		return 0, true
	}
	return 0, false
}

// lockWaitContext is ctx with the session's innodb_lock_wait_timeout for
// row lock waits (MySQL's per-session timeout; it was ignored, so every
// wait lasted the server's 50 s).
func (db *DB) lockWaitContext(ctx context.Context) context.Context {
	sess := sessionFrom(ctx)
	if sess == nil {
		return ctx
	}
	sess.mu.Lock()
	v, ok := sess.systemVars["INNODB_LOCK_WAIT_TIMEOUT"]
	sess.mu.Unlock()
	if n, isInt := v.(int64); ok && isInt && n > 0 {
		return catalog.WithLockWaitTimeout(ctx, time.Duration(n)*time.Second)
	}
	return ctx
}

// saveSQLMode returns a function that puts the session's sql_mode (and the
// switches derived from it) back as they are now.
func (s *Session) saveSQLMode() func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	mode, had := s.systemVars["SQL_MODE"]
	ansiQuotes, pipesAsConcat, noAutoValueOnZero := s.ansiQuotes, s.pipesAsConcat, s.noAutoValueOnZero
	noBackslashEscapes, modeFlags, nonStrict := s.noBackslashEscapes, s.modeFlags, s.nonStrict
	legacyGrouping := s.legacyRoutineGrouping
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if had {
			if s.systemVars == nil {
				s.systemVars = make(map[string]interface{})
			}
			s.systemVars["SQL_MODE"] = mode
		} else {
			delete(s.systemVars, "SQL_MODE")
		}
		s.ansiQuotes, s.pipesAsConcat, s.noAutoValueOnZero = ansiQuotes, pipesAsConcat, noAutoValueOnZero
		s.noBackslashEscapes, s.modeFlags, s.nonStrict = noBackslashEscapes, modeFlags, nonStrict
		s.legacyRoutineGrouping = legacyGrouping
	}
}

// effectiveSQLMode is the session's sql_mode as stored with a routine or
// trigger created in it: the session's, else MySQL 8.4's default
// (NewSession stores the server's when it differs).
func (s *Session) effectiveSQLMode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if mode, ok := s.systemVars["SQL_MODE"].(string); ok {
		return mode
	}
	return catalog.DefaultSQLMode
}

// SessionSQLMode implements catalog.SessionSQLModeReader: @@sql_mode read
// in a stored program body.
func (s *Session) SessionSQLMode() string { return s.effectiveSQLMode() }

// SessionSystemVariable is the session's own value of system variable
// name, if it holds one (catalog.SessionVariableReader).
func (s *Session) SessionSystemVariable(name string) (interface{}, bool) {
	return s.SystemVariable("@@" + name)
}

// enterRoutineSQLMode makes mode, a procedure's creation sql_mode, the
// session's while the procedure runs (callers restore the caller's with
// saveSQLMode). A procedure without a stored mode keeps the caller's
// sql_mode but runs without ONLY_FULL_GROUP_BY checks, as such
// procedures always did.
func (s *Session) enterRoutineSQLMode(mode *string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if mode == nil {
		s.legacyRoutineGrouping = true
		return
	}
	s.legacyRoutineGrouping = false
	s.setSwitchLocked("SQL_MODE", *mode)
}

// sqlModeFlags is the session's sql_mode switches the evaluator reads.
func (s *Session) sqlModeFlags() catalog.SQLModeFlags {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.modeFlags
	f.GroupByChecks = s.groupByChecks
	f.NotStrict = s.nonStrict
	if s.groupByChecks && !s.legacyRoutineGrouping {
		// The effective sql_mode: the session's, else MySQL 8.4's default
		// (NewSession stores the server's when it differs). Stored modes
		// are normalized, so ANSI is spelled out.
		mode, ok := s.systemVars["SQL_MODE"].(string)
		if !ok {
			mode = catalog.DefaultSQLMode
		}
		for _, m := range strings.Split(mode, ",") {
			if strings.EqualFold(strings.TrimSpace(m), "ONLY_FULL_GROUP_BY") {
				f.OnlyFullGroupBy = true
			}
		}
	}
	if v, ok := s.systemVars["DIV_PRECISION_INCREMENT"]; ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 0 && n <= 30 {
			f.DivPrecisionIncrement = int(n) + 1
		}
	}
	for name, field := range map[string]*int64{"AUTO_INCREMENT_INCREMENT": &f.AutoIncrementIncrement, "AUTO_INCREMENT_OFFSET": &f.AutoIncrementOffset} {
		if v, ok := s.systemVars[name]; ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 1 && n <= 65535 {
				*field = n
			}
		}
	}
	return f
}

// parserModes are the sql_mode switches the parser reads for sql:
// HIGH_NOT_PRECEDENCE when it has a NOT, REAL_AS_FLOAT when it names
// REAL (statements without them keep the statement cache).
func (s *Session) parserModes(sql string) (highNot, realAsFloat bool) {
	if s == nil {
		return false, false
	}
	s.mu.Lock()
	f := s.modeFlags
	s.mu.Unlock()
	if !f.HighNotPrecedence && !f.RealAsFloat {
		return false, false
	}
	up := strings.ToUpper(sql)
	return f.HighNotPrecedence && strings.Contains(up, "NOT"), f.RealAsFloat && strings.Contains(up, "REAL")
}

// unscopedVariableName is a SET assignment's system variable name as
// written, without @@ and its scope (MySQL's 1193 names it so).
func unscopedVariableName(name string) string {
	n := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(name), "@@"))
	for _, p := range []string{"SESSION", "LOCAL", "GLOBAL", "PERSIST_ONLY", "PERSIST"} {
		if len(n) > len(p) && strings.EqualFold(n[:len(p)], p) && (n[len(p)] == '.' || n[len(p)] == ' ') {
			n = strings.TrimSpace(n[len(p)+1:])
			break
		}
	}
	return strings.Trim(strings.TrimPrefix(n, "@@"), "`")
}
