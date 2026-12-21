package engine

import (
	"errors"
	"fmt"
	"strings"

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
	case "GLOBAL", "PERSIST", "PERSIST_ONLY":
		return nil // the server's default: sessions keep theirs
	case "SESSION", "LOCAL":
		if readOnly != nil {
			v := int64(0)
			if *readOnly {
				v = 1
			}
			s.SetSystemVariable("TRANSACTION_READ_ONLY", v)
		}
		if isolation != "" {
			s.SetSystemVariable("TRANSACTION_ISOLATION", isolation)
			s.SetSystemVariable("TX_ISOLATION", isolation)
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

// isolationNow is the isolation level the session chose for its next
// transaction (SET TRANSACTION, else the session's transaction_isolation),
// or "" when it chose none and the server's default applies.
func (s *Session) isolationNow() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	iso := s.nextTxnIsolation
	if iso == "" {
		if v, ok := s.systemVars["TRANSACTION_ISOLATION"]; ok {
			iso = fmt.Sprint(v)
		} else if v, ok := s.systemVars["TX_ISOLATION"]; ok {
			iso = fmt.Sprint(v)
		}
	}
	return iso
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
