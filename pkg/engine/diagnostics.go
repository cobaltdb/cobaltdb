package engine

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's diagnostics area per session: the conditions (warnings, notes,
// the error) of the last statement, read by SHOW WARNINGS / SHOW ERRORS,
// SHOW COUNT(*) WARNINGS|ERRORS, @@warning_count / @@error_count and the
// warning count of OK and EOF packets. Every statement replaces them
// except the statements reading them. The catalog records conditions on
// the statement's goroutine (catalog.BindWarnings); the protocol records
// errors (RecordError), since it owns their MySQL codes.

// noWarnings is the collector of a statement without a session.
func noWarnings() ([]catalog.Condition, int) { return nil, 0 }

// withParseWarnings puts the warnings MySQL raises while reading sql
// before the statement's own: 4164 for each executable comment whose
// version is not followed by whitespace (query.VersionCommentWarnings).
// They are added when collected, so a statement that restarts
// (catalog.ResetWarnings) keeps them, and a cached parse gets them too.
func withParseWarnings(sql string, stmt query.Statement, collect func() ([]catalog.Condition, int)) func() ([]catalog.Condition, int) {
	n := query.VersionCommentWarnings(sql)
	values := 0
	if strings.Contains(strings.ToUpper(sql), "VALUES") {
		values = valuesFunctionCalls(stmt)
	}
	var delayed error
	if ins, ok := stmt.(*query.InsertStmt); ok && ins.Delayed != "" {
		delayed = fmt.Errorf("%s DELAYED is no longer supported. The statement was converted to %s.", ins.Delayed, ins.Delayed) //nolint:staticcheck // MySQL's message (3005)
	}
	noCache := query.NoCacheModifiers(sql)
	var declaresTypes bool
	switch stmt.(type) {
	case *query.CreateTableStmt, *query.AlterTableStmt, *query.CreateProcedureStmt:
		declaresTypes = true
	}
	deprecated := query.DeprecationWarnings(sql, declaresTypes)
	hashNotes := 0
	switch stmt.(type) {
	case *query.CreateTableStmt, *query.AlterTableStmt, *query.CreateIndexStmt:
		hashNotes = query.HashIndexNotes(sql) // KEY k (a) USING HASH: note 3502
	}
	if n == 0 && values == 0 && delayed == nil && noCache == 0 && len(deprecated) == 0 && hashNotes == 0 {
		return collect
	}
	valuesErr := query.ValuesFunctionNoReplacement
	if _, insert := stmt.(*query.InsertStmt); insert {
		valuesErr = query.ValuesFunctionDeprecated
	}
	return func() ([]catalog.Condition, int) {
		conds, total := collect()
		out := make([]catalog.Condition, 0, n+values+len(conds)+1)
		if delayed != nil {
			out = append(out, catalog.Condition{Level: "Warning", Err: delayed})
			total++
		}
		for i := 0; i < n; i++ {
			out = append(out, catalog.Condition{Level: "Warning", Err: query.VersionCommentNoSpace})
		}
		for i := 0; i < values; i++ {
			out = append(out, catalog.Condition{Level: "Warning", Err: valuesErr})
		}
		for i := 0; i < noCache; i++ {
			out = append(out, catalog.Condition{Level: "Warning", Err: query.NoCacheDeprecated})
		}
		for _, w := range deprecated {
			out = append(out, catalog.Condition{Level: "Warning", Err: w})
		}
		for i := 0; i < hashNotes; i++ {
			out = append(out, catalog.Condition{Level: "Note", Err: query.HashIndexNote})
		}
		return append(out, conds...), total + n + values + noCache + len(deprecated) + hashNotes
	}
}

// valuesFunctionCalls counts the VALUES(col) calls in a statement, which
// MySQL 8.4 warns about when it parses them (one warning per call).
func valuesFunctionCalls(stmt query.Statement) int {
	n := 0
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value, depth int)
	walk = func(v reflect.Value, depth int) {
		if depth > 200 {
			return
		}
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem(), depth+1)
			}
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			if fc, ok := v.Interface().(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "VALUES") {
				n++
			}
			walk(v.Elem(), depth+1)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i), depth+1)
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i), depth+1)
			}
		}
	}
	walk(reflect.ValueOf(stmt), 0)
	return n
}

// Diagnostic is one condition as SHOW WARNINGS lists it.
type Diagnostic struct {
	Level   string // "Note", "Warning" or "Error"
	Code    int
	Message string
	State   string // SQLSTATE when known (GET DIAGNOSTICS)
}

var conditionFormatter atomic.Pointer[func(error, string) (int, string)]

// SetConditionFormatter registers the mapping of a recorded condition to
// its MySQL code and message (database names the session's database);
// the MySQL protocol package registers it. Without it the code is 0 and
// the message the error's text, except for duplicate keys (1062, MySQL's
// message: catalog.DuplicateKeyError).
func SetConditionFormatter(f func(err error, database string) (int, string)) {
	conditionFormatter.Store(&f)
}

// RecordConditions makes conds the session's conditions (a statement
// the server answers itself, such as account management): none clears
// the previous statement's.
func (s *Session) RecordConditions(conds []Diagnostic) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.diag = append([]Diagnostic(nil), conds...)
	s.diagCount = len(conds)
	s.diagRead = false
	s.setDiagnosticVarsLocked(len(conds), 0)
}

// RecordError makes err the session's only condition (a statement that
// failed), as MySQL's diagnostics area holds it.
func (s *Session) RecordError(code int, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.diag = append(s.failedDiag, Diagnostic{Level: "Error", Code: code, Message: msg})
	s.diagCount = s.failedCount + 1
	s.failedDiag, s.failedCount = nil, 0
	s.diagRead = false
	s.setDiagnosticVarsLocked(s.diagCount, 1)
	s.recordFailedLocked()
}

// recordFailureConditions keeps the conditions a statement raised before
// it failed for RecordError, which puts its error after them, as MySQL's
// diagnostics area holds a failed statement's warnings.
func (s *Session) recordFailureConditions(conds []catalog.Condition, total int) {
	conds, total = s.limitConditions(conds, total)
	diag := s.formatConditions(conds)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failedDiag, s.failedCount = diag, total
}

// rowCount is what ROW_COUNT() reports: the last statement's count (it
// read a user variable named ROW_COUNT, so GET DIAGNOSTICS ... ROW_COUNT
// was always 0).
func (s *Session) rowCount() interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["ROW_COUNT"]; ok && v != nil {
		return v
	}
	return int64(0)
}

// recordFailedLocked records a statement that failed: ROW_COUNT() is -1
// after it, as in MySQL. s.mu must be held.
func (s *Session) recordFailedLocked() {
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["ROW_COUNT"] = int64(-1)
}

// recordConditions replaces the session's conditions with a successful
// statement's (none clears them).
func (s *Session) recordConditions(conds []catalog.Condition, total int) {
	conds, total = s.limitConditions(conds, total)
	diag := s.formatConditions(conds)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failedDiag, s.failedCount = nil, 0
	s.diagRead = false
	if total == 0 && len(s.diag) == 0 && s.diagCount == 0 {
		return
	}
	s.diag = diag
	s.diagCount = total
	s.setDiagnosticVarsLocked(total, 0)
}

// limitConditions applies the session's sql_notes and max_error_count to
// a statement's conditions, as MySQL's diagnostics area does: with
// sql_notes off notes are neither kept nor counted, and only the first
// max_error_count conditions are kept while warning_count counts them all.
func (s *Session) limitConditions(conds []catalog.Condition, total int) ([]catalog.Condition, int) {
	s.mu.Lock()
	notes, hasNotes := s.systemVars["SQL_NOTES"]
	limit, hasLimit := s.systemVars["MAX_ERROR_COUNT"]
	s.mu.Unlock()
	if hasNotes && fmt.Sprint(notes) == "0" {
		kept := conds[:0:0]
		for _, c := range conds {
			if strings.EqualFold(c.Level, "Note") {
				total--
				continue
			}
			kept = append(kept, c)
		}
		conds = kept
	}
	if hasLimit {
		if n, err := strconv.Atoi(fmt.Sprint(limit)); err == nil && n >= 0 && n < len(conds) {
			conds = conds[:n]
		}
	}
	if total < len(conds) {
		total = len(conds)
	}
	return conds, total
}

// formatConditions words conds as the session's diagnostics.
func (s *Session) formatConditions(conds []catalog.Condition) []Diagnostic {
	var diag []Diagnostic
	if len(conds) > 0 {
		db := s.Database()
		format := conditionFormatter.Load()
		diag = make([]Diagnostic, len(conds))
		for i, c := range conds {
			d := Diagnostic{Level: c.Level, Message: c.Err.Error()}
			if _, state := routineErrorCode(c.Err); state != "" {
				d.State = state
			}
			var coded *CodedError
			if format != nil {
				d.Code, d.Message = (*format)(c.Err, db)
			} else if errors.As(c.Err, &coded) {
				d.Code, d.Message = int(coded.Code), coded.Msg
			} else if dup := (*catalog.DuplicateKeyError)(nil); errors.As(c.Err, &dup) {
				// Without the protocol's formatter (an embedded program
				// not linking pkg/protocol) a duplicate key skipped by
				// INSERT IGNORE still reads as MySQL's Warning 1062.
				d.Code, d.Message = 1062, dup.MySQLMessage()
			}
			diag[i] = d
		}
	}
	return diag
}

func (s *Session) setDiagnosticVarsLocked(warnings, errors int) {
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["WARNING_COUNT"] = int64(warnings)
	s.systemVars["ERROR_COUNT"] = int64(errors)
}

// WarningCount is the number of conditions of the last statement
// (MySQL's warning_count, errors included).
//
// A statement reading the conditions (SHOW WARNINGS, SHOW COUNT(*)
// ERRORS, ...) leaves them in place but raised none itself: its OK and
// EOF packets count 0, as MySQL's do.
func (s *Session) WarningCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.diagRead {
		return 0
	}
	return s.diagCount
}

// noteDiagnosticsRead marks the last statement as one that read the
// conditions (readsDiagnostics).
func (s *Session) noteDiagnosticsRead() {
	s.mu.Lock()
	s.diagRead = true
	s.mu.Unlock()
}

// Diagnostics returns the last statement's conditions.
func (s *Session) Diagnostics() []Diagnostic {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Diagnostic(nil), s.diag...)
}

// readsDiagnostics reports statements that leave the conditions in place:
// SHOW WARNINGS / ERRORS and their COUNT(*) forms.
func readsDiagnostics(stmt query.Statement) bool {
	if _, ok := stmt.(*query.GetDiagnosticsStmt); ok {
		return true
	}
	if s, ok := stmt.(*query.ShowInfoStmt); ok {
		switch s.Kind {
		case "WARNINGS", "ERRORS", "COUNT WARNINGS", "COUNT ERRORS":
			return true
		}
	}
	return false
}

// showDiagnostics answers SHOW WARNINGS / SHOW ERRORS [LIMIT] and SHOW
// COUNT(*) WARNINGS / ERRORS from the session's conditions.
func showDiagnostics(sess *Session, stmt *query.ShowInfoStmt) *Rows {
	var diag []Diagnostic
	var count int
	if sess != nil {
		sess.mu.Lock()
		diag = append([]Diagnostic(nil), sess.diag...)
		count = sess.diagCount
		sess.mu.Unlock()
	}
	errorsOnly := stmt.Kind == "ERRORS" || stmt.Kind == "COUNT ERRORS"
	if errorsOnly {
		var only []Diagnostic
		for _, d := range diag {
			if d.Level == "Error" {
				only = append(only, d)
			}
		}
		diag, count = only, len(only)
	}
	switch stmt.Kind {
	case "COUNT WARNINGS":
		return NewRows([]string{"@@session.warning_count"}, [][]interface{}{{int64(count)}})
	case "COUNT ERRORS":
		return NewRows([]string{"@@session.error_count"}, [][]interface{}{{int64(count)}})
	}
	if stmt.Offset > 0 {
		if stmt.Offset >= len(diag) {
			diag = nil
		} else {
			diag = diag[stmt.Offset:]
		}
	}
	if stmt.Limited && stmt.Limit < len(diag) {
		diag = diag[:stmt.Limit]
	}
	rows := make([][]interface{}, len(diag))
	for i, d := range diag {
		rows[i] = []interface{}{d.Level, int64(d.Code), d.Message}
	}
	return NewRows([]string{"Level", "Code", "Message"}, rows)
}
