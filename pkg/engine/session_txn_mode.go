package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A session's transaction access mode, as in MySQL: SET SESSION
// TRANSACTION READ ONLY and SET transaction_read_only = 1 make the
// session's statements and transactions read-only, SET TRANSACTION READ
// ONLY (no scope) applies to the session until its next transaction ends,
// and START TRANSACTION READ ONLY | READ WRITE decides for that
// transaction. Writes are refused with 1792, except to temporary tables.
// Both SET forms were accepted and ignored, so writes went through.

// errTxnCharacteristicsInTxn is MySQL's 1568.
var errTxnCharacteristicsInTxn = errors.New("Transaction characteristics can't be changed while a transaction is in progress") //nolint:staticcheck // MySQL's message (1568)

// transactionCharacteristics reads SET [GLOBAL | SESSION | LOCAL]
// TRANSACTION characteristic, ... from a SET statement's text. readOnly is
// nil when the statement sets no access mode; isolation is "" when no
// ISOLATION LEVEL clause is present. ok is false for other SET statements.
func transactionCharacteristics(variable string) (scope string, readOnly *bool, isolation string, ok bool) {
	words := strings.Fields(strings.ToUpper(strings.ReplaceAll(variable, ",", " , ")))
	if len(words) > 0 {
		switch words[0] {
		case "GLOBAL", "SESSION", "LOCAL", "PERSIST", "PERSIST_ONLY":
			scope, words = words[0], words[1:]
		}
	}
	if len(words) == 0 || words[0] != "TRANSACTION" {
		return "", nil, "", false
	}
	for i := 1; i < len(words); i++ {
		if words[i] == "READ" && i+1 < len(words) {
			switch words[i+1] {
			case "ONLY":
				ro := true
				readOnly = &ro
				i++
			case "WRITE":
				ro := false
				readOnly = &ro
				i++
			}
			continue
		}
		if words[i] == "ISOLATION" && i+2 < len(words) && words[i+1] == "LEVEL" {
			level := words[i+2]
			if i+3 < len(words) && (level == "READ" || level == "REPEATABLE") {
				level = level + "-" + words[i+3]
				i += 3
			} else {
				i += 2
			}
			if norm, valid := normalizeIsolationLevel(level); valid {
				isolation = norm
			}
		}
	}
	return scope, readOnly, isolation, true
}

// normalizeIsolationLevel normalizes MySQL isolation level strings (space or
// hyphen separated, case-insensitive) into MySQL's canonical hyphenated form.
func normalizeIsolationLevel(raw string) (string, bool) {
	s := strings.ToUpper(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, " ", "-")
	s = strings.ReplaceAll(s, "_", "-")
	switch s {
	case "READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE":
		return s, true
	}
	return "", false
}

// applyTransactionCharacteristics runs a SET ... TRANSACTION statement on
// sess; active reports an open transaction.
func (s *Session) applyTransactionCharacteristics(scope string, readOnly *bool, isolation string, active bool) error {
	switch scope {
	case "GLOBAL", "PERSIST":
		// The server's value, which sessions created afterwards start
		// with; this session keeps its own.
		if isolation != "" {
			catalog.SetServerTransactionIsolation(isolation)
		}
		if readOnly != nil {
			catalog.SetServerTransactionReadOnly(*readOnly)
		}
		return nil
	case "PERSIST_ONLY":
		return nil // only the persisted value, which is not kept here
	case "SESSION", "LOCAL":
		if readOnly != nil {
			v := int64(0)
			if *readOnly {
				v = 1
			}
			s.SetSystemVariable("TRANSACTION_READ_ONLY", v)
		}
		if isolation != "" {
			s.setSessionIsolation(isolation)
		}
		return nil
	}
	if active {
		return errTxnCharacteristicsInTxn
	}
	s.mu.Lock()
	if readOnly != nil {
		s.nextTxnReadOnly = readOnly
	}
	if isolation != "" {
		s.nextTxnIsolation = isolation
	}
	s.mu.Unlock()
	return nil
}

// readOnlyNow reports whether the session's next transaction (or
// autocommit statement) is read-only.
func (s *Session) readOnlyNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextTxnReadOnly != nil {
		return *s.nextTxnReadOnly
	}
	v, ok := s.systemVars["TRANSACTION_READ_ONLY"]
	return ok && fmt.Sprint(v) == "1"
}

// repeatableReadNow reports whether the session's next transaction should
// run with consistent snapshot isolation (REPEATABLE-READ or SERIALIZABLE).
func (s *Session) repeatableReadNow() bool {
	iso := s.isolationNow()
	return iso == "REPEATABLE-READ" || iso == "SERIALIZABLE"
}

// isolationNow is the isolation level effective for the session's next
// transaction (SET TRANSACTION, else the session's transaction_isolation,
// defaulting to catalog.DefaultTransactionIsolation).
func (s *Session) isolationNow() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextTxnIsolation != "" {
		return s.nextTxnIsolation
	}
	if v, ok := s.systemVars["TRANSACTION_ISOLATION"]; ok {
		return fmt.Sprint(v)
	}
	return catalog.DefaultTransactionIsolation
}

// setSessionIsolation sets the session's transaction_isolation.
func (s *Session) setSessionIsolation(level string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setSwitchLocked("TRANSACTION_ISOLATION", level)
}

// requestRelease records COMMIT/ROLLBACK RELEASE: the server closes the
// connection once the statement is answered.
func (s *Session) requestRelease() {
	s.mu.Lock()
	s.release = true
	s.mu.Unlock()
}

// TakeRelease reports (once) that the session's last statement was a
// COMMIT or ROLLBACK RELEASE, after which MySQL ends the session.
func (s *Session) TakeRelease() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.release
	s.release = false
	return r
}

// transactionEnded forgets SET TRANSACTION's one-shot access mode and
// isolation level once the transaction it applied to ends.
func (s *Session) transactionEnded() {
	s.mu.Lock()
	s.nextTxnReadOnly = nil
	s.nextTxnIsolation = ""
	s.mu.Unlock()
}

// writesTemporaryOnly reports a statement whose writes go to temporary
// tables only, which read-only transactions allow (MySQL).
func (db *DB) writesTemporaryOnly(stmt query.Statement) bool {
	temporary := func(name string) bool {
		t, err := db.catalog.GetTable(name)
		return err == nil && t != nil && t.Temporary
	}
	switch s := stmt.(type) {
	case *query.InsertStmt:
		return temporary(s.Table)
	case *query.UpdateStmt:
		return len(s.Joins) == 0 && s.From == nil && temporary(s.Table)
	case *query.DeleteStmt:
		return len(s.ExtraTargets) == 0 && len(s.Using) == 0 && temporary(s.Table)
	case *query.CreateTableStmt:
		return s.Temporary
	case *query.DropTableStmt:
		return s.Temporary
	}
	return false
}

// temporaryDMLOnly is writesTemporaryOnly without CREATE/DROP TEMPORARY
// TABLE: a read-only transaction or session changes temporary tables by
// DML only, as MySQL's (1792 for their DDL).
func (db *DB) temporaryDMLOnly(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.CreateTableStmt, *query.DropTableStmt:
		return false
	}
	return db.writesTemporaryOnly(stmt)
}

// isolationLevels are transaction_isolation's values by their numbers.
var isolationLevels = []string{"READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE"}

// transactionVariable reports which transaction characteristic a SET
// assignment names: "isolation" (transaction_isolation, tx_isolation),
// "readonly" (transaction_read_only, tx_read_only) or "".
func transactionVariable(name string) string {
	switch systemVarName(strings.ReplaceAll(name, " ", "")) {
	case "TRANSACTION_ISOLATION", "TX_ISOLATION":
		return "isolation"
	case "TRANSACTION_READ_ONLY", "TX_READ_ONLY":
		return "readonly"
	}
	return ""
}

// nextTransactionScope reports SET @@transaction_isolation (or
// @@transaction_read_only) with no scope, which MySQL applies to the next
// transaction only, as SET TRANSACTION does (SET transaction_isolation is
// the session's).
func nextTransactionScope(name string) bool {
	n := strings.ToUpper(strings.ReplaceAll(name, " ", ""))
	if !strings.HasPrefix(n, "@@") {
		return false
	}
	n = n[2:]
	for _, p := range []string{"SESSION", "LOCAL", "GLOBAL", "PERSIST"} {
		if strings.HasPrefix(n, p) {
			return false
		}
	}
	return true
}

// variableValueError is MySQL's 1231 for a value a variable does not take.
func variableValueError(name string, v interface{}) error {
	text := "NULL"
	if v != nil {
		text = fmt.Sprint(v)
	}
	return fmt.Errorf("Variable '%s' can't be set to the value of '%s'", strings.ToLower(name), text) //nolint:staticcheck // MySQL's message (1231)
}

// isolationValue reads a value assigned to transaction_isolation: a level
// as MySQL names it (any case, hyphenated), its number (0-3), or DEFAULT,
// the server's level for a session and the built-in default for the
// server.
func isolationValue(name string, v interface{}, global bool) (string, error) {
	switch x := v.(type) {
	case int64:
		if x >= 0 && int(x) < len(isolationLevels) {
			return isolationLevels[x], nil
		}
	case string:
		up := strings.ToUpper(x)
		if up == "DEFAULT" {
			if global {
				return catalog.DefaultTransactionIsolation, nil
			}
			return catalog.ServerTransactionIsolation(), nil
		}
		for _, level := range isolationLevels {
			if up == level {
				return level, nil
			}
		}
	}
	return "", variableValueError(name, v)
}

// readOnlyValue reads a value assigned to transaction_read_only: 0/1,
// ON/OFF, TRUE/FALSE or DEFAULT (the server's value for a session, off
// for the server).
func readOnlyValue(name string, v interface{}, global bool) (bool, error) {
	switch x := v.(type) {
	case int64:
		if x == 0 || x == 1 {
			return x == 1, nil
		}
	case bool:
		return x, nil
	case string:
		switch strings.ToUpper(x) {
		case "DEFAULT":
			return !global && catalog.ServerTransactionReadOnly(), nil
		case "ON", "TRUE", "1":
			return true, nil
		case "OFF", "FALSE", "0":
			return false, nil
		}
	}
	return false, variableValueError(name, v)
}

// setTransactionVariable runs a SET assignment of transaction_isolation or
// transaction_read_only (kind, transactionVariable): GLOBAL/PERSIST set
// the server's value for new sessions, SET @@transaction_isolation the
// next transaction's (1568 inside one), any other form the session's.
func (db *DB) setTransactionVariable(ctx context.Context, sess *Session, a *query.SetAssignment, args []interface{}, kind string, inTxn bool) error {
	v, _, err := db.setAssignmentValue(ctx, a, args)
	if err != nil {
		return err
	}
	name := systemVarName(strings.ReplaceAll(a.Name, " ", ""))
	upper := strings.ToUpper(strings.ReplaceAll(a.Name, " ", ""))
	persistOnly := strings.Contains(upper, "PERSIST_ONLY")
	global := globalScope(a.Name)
	if kind == "isolation" {
		level, err := isolationValue(name, v, global)
		if err != nil {
			return err
		}
		switch {
		case persistOnly:
		case global:
			catalog.SetServerTransactionIsolation(level)
		case nextTransactionScope(a.Name):
			return sess.applyTransactionCharacteristics("", nil, level, inTxn)
		default:
			sess.setSessionIsolation(level)
		}
		return nil
	}
	on, err := readOnlyValue(name, v, global)
	if err != nil {
		return err
	}
	switch {
	case persistOnly:
	case global:
		catalog.SetServerTransactionReadOnly(on)
	case nextTransactionScope(a.Name):
		return sess.applyTransactionCharacteristics("", &on, "", inTxn)
	default:
		n := int64(0)
		if on {
			n = 1
		}
		sess.SetSystemVariable("TRANSACTION_READ_ONLY", n)
	}
	return nil
}

// consumesNextTransaction reports an autocommit statement that runs a
// transaction of its own, which uses up SET TRANSACTION's one-shot
// characteristics when it succeeds, as MySQL's does: data changes, reads
// of a table (information_schema and SHOW TABLES too), not SELECT 1, SET
// or a failed statement.
func (db *DB) consumesNextTransaction(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt, *query.LoadDataStmt,
		*query.ShowTablesStmt, *query.ShowInfoStmt:
		return true
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
		for _, name := range db.catalog.ReadTables(stmt) {
			if name != "" {
				return true
			}
		}
	}
	return false
}

// endAutocommitStatement forgets the session's one-shot transaction
// characteristics after an autocommit statement that used them
// (consumesNextTransaction); wasActive tells whether a transaction was
// open when the statement began.
func (db *DB) endAutocommitStatement(sess *Session, stmt query.Statement, wasActive bool, err error) {
	if sess == nil || err != nil || wasActive || db.catalog.IsTransactionActive() {
		return
	}
	sess.mu.Lock()
	pending := sess.nextTxnIsolation != "" || sess.nextTxnReadOnly != nil
	sess.mu.Unlock()
	if pending && db.consumesNextTransaction(stmt) {
		sess.transactionEnded()
	}
}

// SetsServerVariables reports a SET statement that changes the server's
// own values (SET GLOBAL|PERSIST transaction_isolation or
// transaction_read_only, SET GLOBAL TRANSACTION ...), which MySQL allows
// only to holders of SYSTEM_VARIABLES_ADMIN: protocol servers refuse it to
// other users (1227).
func SetsServerVariables(stmt query.Statement) bool {
	set, ok := stmt.(*query.SetVarStmt)
	if !ok {
		return false
	}
	if scope, _, _, ok := transactionCharacteristics(set.Variable); ok {
		return scope == "GLOBAL" || scope == "PERSIST" || scope == "PERSIST_ONLY"
	}
	for _, a := range set.Assignments {
		if globalScope(a.Name) && transactionVariable(a.Name) != "" {
			return true
		}
	}
	return false
}
