package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SQL-level prepared statements (PREPARE / EXECUTE / DEALLOCATE PREPARE)
// and DO. A prepared statement is the session's: its text is kept by name
// and parsed again by EXECUTE, which binds the USING user variables to its
// ? placeholders.

// maxSessionPreparedStatements bounds one session's prepared statements
// (MySQL's max_prepared_stmt_count is server-wide, 16382 by default).
const maxSessionPreparedStatements = 16382

func (s *Session) setPrepared(name, sql string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.ToLower(name)
	if _, exists := s.prepared[key]; !exists && len(s.prepared) >= maxSessionPreparedStatements {
		return fmt.Errorf("can't create more than max_prepared_stmt_count statements (current value: %d)", maxSessionPreparedStatements)
	}
	if s.prepared == nil {
		s.prepared = make(map[string]string)
	}
	s.prepared[key] = sql
	return nil
}

func (s *Session) preparedSQL(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sql, ok := s.prepared[strings.ToLower(name)]
	return sql, ok
}

func (s *Session) deallocate(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.ToLower(name)
	_, ok := s.prepared[key]
	delete(s.prepared, key)
	return ok
}

// errExecuteArguments is MySQL's 1210: EXECUTE's USING list does not
// match the statement's placeholders.
var errExecuteArguments = errors.New("Incorrect arguments to EXECUTE") //nolint:staticcheck // MySQL's message

var errNoSessionForPrepare = errors.New("PREPARE, EXECUTE and DEALLOCATE PREPARE need a session (a server connection)")

func (db *DB) executePrepare(ctx context.Context, s *query.PrepareStmt) error {
	sess := sessionFrom(ctx)
	if sess == nil {
		return errNoSessionForPrepare
	}
	text := s.SQL
	if s.FromVariable != "" {
		v, _ := sess.variable(s.FromVariable)
		str, ok := v.(string)
		if !ok {
			return fmt.Errorf("PREPARE %s FROM %s: the variable does not hold statement text", s.Name, s.FromVariable)
		}
		text = str
	}
	text = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	// Parse now so a bad statement fails at PREPARE, as in MySQL.
	placeholders := query.CountPlaceholders(text)
	stmt, err := db.parseForSession(ctx, text, make([]interface{}, placeholders))
	if err != nil {
		return err
	}
	if missing := db.preparedMissingTable(ctx, stmt); missing != "" {
		// MySQL resolves a prepared statement's tables at PREPARE (1146);
		// one naming a missing table was kept and failed at EXECUTE.
		return fmt.Errorf("table '%s' not found", missing)
	}
	return sess.setPrepared(s.Name, text)
}

// preparedMissingTable is a table a prepared SELECT/INSERT/UPDATE/DELETE
// names that does not exist (session temporary tables count), or "".
func (db *DB) preparedMissingTable(ctx context.Context, stmt query.Statement) string {
	var target string
	switch s := stmt.(type) {
	case *query.SelectStmt:
	case *query.InsertStmt:
		target = s.Table
	case *query.UpdateStmt:
		target = s.Table
	case *query.DeleteStmt:
		target = s.Table
	default:
		return ""
	}
	bound, err := db.bindTemporaryTables(ctx, stmt)
	if err != nil {
		return ""
	}
	names := query.TablesReadBy(bound)
	if target != "" {
		switch s := bound.(type) {
		case *query.InsertStmt:
			names = append(names, s.Table)
		case *query.UpdateStmt:
			names = append(names, s.Table)
		case *query.DeleteStmt:
			names = append(names, s.Table)
		}
	}
	for _, t := range names {
		if t == "" || strings.Contains(t, ".") || strings.EqualFold(t, "dual") {
			continue
		}
		if _, err := db.catalog.GetTable(t); err == nil {
			continue
		}
		if v, err := db.catalog.GetView(t); err == nil && v != nil {
			continue
		}
		if name, ok := temporaryTableUserName(t); ok {
			return name
		}
		return t
	}
	return ""
}

// preparedExecution returns the statement EXECUTE runs and its arguments.
func (db *DB) preparedExecution(ctx context.Context, s *query.ExecutePreparedStmt) (string, query.Statement, []interface{}, error) {
	sess := sessionFrom(ctx)
	if sess == nil {
		return "", nil, nil, errNoSessionForPrepare
	}
	text, ok := sess.preparedSQL(s.Name)
	if !ok {
		return "", nil, nil, fmt.Errorf("Unknown prepared statement handler (%s) given to EXECUTE", s.Name) //nolint:staticcheck // MySQL's message (1243)
	}
	if n := query.CountPlaceholders(text); n != len(s.Using) {
		return "", nil, nil, errExecuteArguments // MySQL's 1210
	}
	args := make([]interface{}, len(s.Using))
	for i, name := range s.Using {
		args[i], _ = sess.variable(name)
	}
	stmt, err := db.parseForSession(ctx, text, args)
	if err != nil {
		return "", nil, nil, err
	}
	if _, nested := stmt.(*query.ExecutePreparedStmt); nested {
		return "", nil, nil, fmt.Errorf("EXECUTE of a prepared EXECUTE is not allowed")
	}
	return text, stmt, args, nil
}

func (db *DB) executeDeallocatePrepare(ctx context.Context, s *query.DeallocatePrepareStmt) error {
	sess := sessionFrom(ctx)
	if sess == nil {
		return errNoSessionForPrepare
	}
	if !sess.deallocate(s.Name) {
		return fmt.Errorf("Unknown prepared statement handler (%s) given to DEALLOCATE PREPARE", s.Name) //nolint:staticcheck // MySQL's message (1243)
	}
	return nil
}

// executeDo runs DO's expressions as a SELECT without FROM (so DO
// GET_LOCK(...) takes the lock) and drops the row.
func (db *DB) executeDo(ctx context.Context, sqlText string, s *query.DoStmt, args []interface{}) error {
	rows, err := db.query(ctx, sqlText, &query.SelectStmt{Columns: s.Exprs}, args)
	if err != nil {
		return err
	}
	return rows.Close()
}
