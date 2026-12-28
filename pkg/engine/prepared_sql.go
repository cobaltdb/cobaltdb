package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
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
			// MySQL reads the variable's value as the statement's text: a
			// number or NULL is a syntax error near it.
			shown := "NULL"
			if v != nil {
				shown = fmt.Sprint(v)
			}
			return &query.SyntaxError{Err: fmt.Errorf("PREPARE %s FROM %s: the variable does not hold statement text", s.Name, s.FromVariable), Near: shown, Line: 1}
		}
		text = str
	}
	text = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	if text == "" {
		sess.deallocate(s.Name)
		return errEmptyQuery
	}
	if err := db.prepareCheck(ctx, text); err != nil {
		// A PREPARE that fails leaves no statement of that name, also when
		// one existed (MySQL: "if the new statement contains an error and
		// cannot be prepared, an error is returned and no statement with
		// the given name exists"); EXECUTE is then 1243.
		sess.deallocate(s.Name)
		return err
	}
	return sess.setPrepared(s.Name, text)
}

// prepareCheck parses and binds a statement for PREPARE without running it.
func (db *DB) prepareCheck(ctx context.Context, text string) error {
	// Parse now so a bad statement fails at PREPARE, as in MySQL.
	placeholders := query.CountPlaceholders(text)
	stmt, err := db.parseForSession(ctx, text, make([]interface{}, placeholders))
	if err != nil {
		return err
	}
	if notPreparable(stmt, text) {
		return errNotPreparable
	}
	if call, ok := stmt.(*query.CallProcedureStmt); ok {
		// MySQL resolves CALL's procedure at PREPARE (1305).
		if _, err := db.catalog.GetProcedure(call.Name); err != nil {
			return err
		}
	}
	if missing := db.preparedMissingTable(ctx, stmt); missing != "" {
		// MySQL resolves a prepared statement's tables at PREPARE (1146);
		// one naming a missing table was kept and failed at EXECUTE.
		return fmt.Errorf("table '%s' not found", missing)
	}
	return db.preparedSelectNames(ctx, stmt, placeholders)
}

// preparedSelectNames binds a prepared SELECT's names as MySQL does at
// PREPARE (#61): an unknown column is 1054 and a name two sources share
// 1052, before EXECUTE and with empty tables. The catalog's schema-only
// checks run first (merged USING names, window partitions, windows of
// nested queries); a SELECT over base tables only is then probed with
// LIMIT 0 and NULL parameters, as COM_STMT_PREPARE's probe
// (PrepareColumns) is, which reads no row. Statements whose probe could
// materialize rows (views, derived tables, CTEs, nested queries) get the
// schema-only checks alone.
func (db *DB) preparedSelectNames(ctx context.Context, stmt query.Statement, placeholders int) error {
	sel, ok := stmt.(*query.SelectStmt)
	if !ok {
		return nil
	}
	bound, err := db.bindTemporaryTables(ctx, sel)
	if err != nil {
		return nil // left to EXECUTE, as before
	}
	if sel, ok = bound.(*query.SelectStmt); !ok {
		return nil
	}
	// CheckPreparedSelect releases the catalog lock before the probe takes
	// it, so a DDL may meanwhile replace a base table by a view: the probe
	// is bound (BindPrepareProbe) and the catalog refuses it, before
	// resolving any source, unless it is still a LIMIT 0 SELECT over base
	// tables only; it is then classified again.
	for attempt := 0; attempt < 3; attempt++ {
		probeSafe, err := db.catalog.CheckPreparedSelect(sel)
		if err != nil || !probeSafe {
			return err
		}
		if prepareProbeHook != nil {
			prepareProbeHook()
		}
		err = db.prepareProbe(ctx, sel, placeholders)
		if !errors.Is(err, catalog.ErrPrepareProbeSourceChanged) {
			return err
		}
	}
	return nil // left to EXECUTE, as before #61
}

// prepareProbe runs sel with LIMIT 0 and NULL parameters (zeros when NULL
// fails, as PrepareColumns retries), straight through executeSelect: no
// row streamer, audit entry or named lock function is involved, and
// scanTableRows answers LIMIT 0 without reading.
func (db *DB) prepareProbe(ctx context.Context, sel *query.SelectStmt, placeholders int) error {
	probe := *sel
	probe.Limit = &query.NumberLiteral{Value: 0, Raw: "0"}
	probe.Offset = nil
	ctx = context.WithValue(ctx, prepareProbeKey{}, true)
	defer db.catalog.BindPrepareProbe()()
	rows, err := db.executeSelect(ctx, &probe, make([]interface{}, placeholders))
	if err != nil && placeholders > 0 && !errors.Is(err, catalog.ErrPrepareProbeSourceChanged) {
		zeros := make([]interface{}, placeholders)
		for i := range zeros {
			zeros[i] = int64(0)
		}
		if retry, retryErr := db.executeSelect(ctx, &probe, zeros); retryErr == nil || errors.Is(retryErr, catalog.ErrPrepareProbeSourceChanged) {
			rows, err = retry, retryErr
		}
	}
	if err != nil {
		return db.nameMissingObject(&probe, err)
	}
	return rows.Close()
}

// prepareProbeHook, when set by a test, runs between PREPARE's
// classification and its probe.
var prepareProbeHook func()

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

// errEmptyQuery is MySQL's 1065 for PREPARE of no statement.
var errEmptyQuery = errors.New("Query was empty") //nolint:staticcheck // MySQL's message

// errNotPreparable is MySQL's 1295 for PREPARE of a statement the
// prepared statement protocol does not take.
var errNotPreparable = errors.New("This command is not supported in the prepared statement protocol yet") //nolint:staticcheck // MySQL's message

// notPreparable reports a statement MySQL 8.4 refuses to PREPARE (1295;
// after parsing it, so a syntax error wins): transaction and session
// control other than COMMIT/ROLLBACK, stored program DDL and bodies'
// statements, diagnostics, CHECK TABLE, LOAD DATA and the prepared
// statement statements themselves.
func notPreparable(stmt query.Statement, text string) bool {
	switch s := stmt.(type) {
	case *query.BeginStmt, *query.SavepointStmt, *query.ReleaseSavepointStmt, *query.UseStmt,
		*query.CreateProcedureStmt, *query.DropProcedureStmt, *query.AlterRoutineStmt,
		*query.CreateTriggerStmt, *query.DropTriggerStmt,
		*query.CreateEventStmt, *query.DropEventStmt, *query.AlterEventStmt,
		*query.XAStmt, *query.LoadDataStmt, *query.SignalStmt, *query.GetDiagnosticsStmt,
		*query.PrepareStmt, *query.ExecutePreparedStmt, *query.DeallocatePrepareStmt:
		return true
	case *query.RollbackStmt:
		return s.ToSavepoint != ""
	case *query.LockTablesStmt:
		return !s.Global // FLUSH TABLES WITH READ LOCK is taken
	case *query.ShowInfoStmt:
		switch s.Kind {
		case "WARNINGS", "ERRORS", "COUNT WARNINGS", "COUNT ERRORS":
			return true
		}
	case *query.TableMaintenanceStmt:
		return s.Op == "CHECK"
	case *query.FlushStmt:
		upper := strings.ToUpper(strings.Join(strings.Fields(text), " "))
		return strings.HasPrefix(upper, "LOCK INSTANCE") || strings.HasPrefix(upper, "UNLOCK INSTANCE")
	}
	return false
}

// rowCountArguments checks EXECUTE's values for LIMIT/OFFSET placeholders
// as MySQL does: an integer (a negative one is 1690), NULL reads as 0, any
// other type is 1210.
func rowCountArguments(stmt query.Statement, args []interface{}) error {
	var err error
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if err != nil || !v.IsValid() {
			return
		}
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			walk(v.Elem())
		case reflect.Interface:
			walk(v.Elem())
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		case reflect.Struct:
			t := v.Type()
			for i := 0; i < v.NumField(); i++ {
				if !t.Field(i).IsExported() {
					continue
				}
				f := v.Field(i)
				if name := t.Field(i).Name; name == "Limit" || name == "Offset" {
					if p, ok := f.Interface().(*query.PlaceholderExpr); ok && p != nil {
						if p.Index >= 0 && p.Index < len(args) {
							err = rowCountArgument(&args[p.Index])
						}
						continue
					}
				}
				walk(f)
			}
		}
	}
	walk(reflect.ValueOf(stmt))
	return err
}

// maxRowCountArgument is the largest LIMIT/OFFSET argument kept as
// given: the parser's cap for literals (2^62).
const maxRowCountArgument = 1 << 62

func rowCountArgument(arg *interface{}) error {
	switch v := (*arg).(type) {
	case nil:
		*arg = int64(0)
	case int64:
		if v < 0 {
			return fmt.Errorf("unsigned integer value is out of range in 'EXECUTE'")
		}
		if v > maxRowCountArgument {
			*arg = int64(maxRowCountArgument)
		}
	case int:
		if v < 0 {
			return fmt.Errorf("unsigned integer value is out of range in 'EXECUTE'")
		}
	case uint64:
		// A count past BIGINT (18446744073709551615, "all rows") is
		// capped as the parser caps a literal one (capRowCountLiteral),
		// so LIMIT + OFFSET stay in range.
		if v > maxRowCountArgument {
			*arg = int64(maxRowCountArgument)
		} else {
			*arg = int64(v)
		}
	default:
		return errExecuteArguments
	}
	return nil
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
		if sv, ok := sess.parseVariable(name); ok {
			if n, isScaled := sv.(query.ScaledNumber); isScaled && strings.IndexByte(n.Text, '.') >= 0 && !strings.ContainsAny(n.Text, "eE") {
				// A DECIMAL variable is a DECIMAL argument: ? + 1 of
				// @x = 1.5 is 2.500000000000000000000000000000, as MySQL
				// types the parameter.
				args[i] = query.Decimal(n.Text)
			}
		}
	}
	stmt, err := db.parseForSession(ctx, text, args)
	if err != nil {
		return "", nil, nil, err
	}
	if err := rowCountArguments(stmt, args); err != nil {
		return "", nil, nil, err
	}
	// The session's temporary tables are read by their own names, as
	// runStatement binds them for statements sent directly (#61: EXECUTE
	// of a SELECT from a temporary table was 1146).
	if stmt, err = db.bindTemporaryTables(ctx, stmt); err != nil {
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
