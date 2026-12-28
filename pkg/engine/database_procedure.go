package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// executeCallProcedure executes CALL procedure_name(params)
func (db *DB) executeCallProcedure(ctx context.Context, stmt *query.CallProcedureStmt, args []interface{}) (Result, error) {
	result, _, _, _, err := db.runCallProcedure(ctx, stmt, args, false)
	return result, err
}

func (db *DB) queryCallProcedure(ctx context.Context, stmt *query.CallProcedureStmt, args []interface{}) (*Rows, error) {
	_, resultRows, columns, values, err := db.runCallProcedure(ctx, stmt, args, true)
	if err != nil {
		return nil, err
	}
	if resultRows != nil {
		resultRows.call = true
		return resultRows, nil
	}
	// A MySQL session reads OUT parameters through the user variables
	// given for them; MySQL's CALL returns no result set for them. The
	// embedded API (no session) gets them as one row.
	if sess := sessionFrom(ctx); len(columns) == 0 || sess != nil {
		// The OK packet reports the last body statement's row count, as
		// MySQL's CALL does.
		var affected int64
		if sess != nil {
			if n := sess.lastRowCount(); n > 0 {
				affected = n
			}
		}
		return &Rows{columns: []string{}, rows: [][]interface{}{}, call: true, affected: affected}, nil
	}
	return &Rows{columns: columns, rows: [][]interface{}{values}, call: true}, nil
}

// CallResultsError is the error a CALL failed with after its body had
// produced result sets (Rows, chained by NextResultSet), which MySQL sends
// to the client before the error. It unwraps to the error; whoever gets
// it owns Rows.
type CallResultsError struct {
	Err  error
	Rows *Rows
}

func (e *CallResultsError) Error() string { return e.Err.Error() }
func (e *CallResultsError) Unwrap() error { return e.Err }

// procedureCallStackKey holds the names of the procedures a CALL runs in.
type procedureCallStackKey struct{}

// maxProcedureCallDepth bounds procedures calling other procedures
// (max_sp_recursion_depth allows 255 recursive calls).
const maxProcedureCallDepth = 300

// maxSPRecursionDepth is the session's max_sp_recursion_depth (0 without
// a session, MySQL's default).
func (s *Session) maxSPRecursionDepth() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	v, ok := s.systemVars["MAX_SP_RECURSION_DEPTH"]
	s.mu.Unlock()
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(fmt.Sprint(v))
	if err != nil || n < 0 {
		return 0
	}
	return min(n, 255)
}

func (db *DB) runCallProcedure(ctx context.Context, stmt *query.CallProcedureStmt, args []interface{}, captureResultRows bool) (Result, *Rows, []string, []interface{}, error) {
	// Get the procedure from catalog
	proc, err := db.catalog.GetProcedure(stmt.Name)
	if err != nil {
		return Result{}, nil, nil, nil, err
	}
	// MySQL refuses recursive procedure calls past the session's
	// max_sp_recursion_depth (0 by default: none); a procedure calling
	// itself overflowed the Go stack and killed the server.
	callers, _ := ctx.Value(procedureCallStackKey{}).([]string)
	recursion := 0
	for _, name := range callers {
		if strings.EqualFold(name, proc.Name) {
			recursion++
		}
	}
	if limit := sessionFrom(ctx).maxSPRecursionDepth(); recursion > limit {
		return Result{}, nil, nil, nil, fmt.Errorf("Recursive limit %d (as set by the max_sp_recursion_depth variable) was exceeded for routine %s", limit, proc.Name) //nolint:staticcheck // MySQL's message (1456)
	}
	if len(callers) == 0 && sessionFrom(ctx) != nil {
		// A session's CALL gives an OUT or INOUT parameter a user
		// variable (1414 otherwise, as in MySQL; the embedded API returns
		// OUT values as a row instead).
		for i, param := range proc.Params {
			if param != nil && (param.Mode == query.TokenOut || param.Mode == query.TokenInout) && i < len(stmt.Args) &&
				stmt.Args[i].Var == "" && stmt.Args[i].Name == "" {
				return Result{}, nil, nil, nil, fmt.Errorf("OUT or INOUT argument %d for routine %s.%s is not a variable or NEW pseudo-variable in BEFORE trigger", i+1, schemaName(ctx), proc.Name) //nolint:staticcheck // MySQL's message (1414)
			}
		}
	}
	if len(callers) >= maxProcedureCallDepth {
		return Result{}, nil, nil, nil, fmt.Errorf("procedure calls nested deeper than %d", maxProcedureCallDepth)
	}
	ctx = context.WithValue(ctx, procedureCallStackKey{}, append(append([]string(nil), callers...), proc.Name))

	// Map procedure parameters to call arguments
	paramMap := make(map[string]interface{})
	paramDefs := make(map[string]*query.ParamDef)
	for _, param := range proc.Params {
		paramDefs[param.Name] = param
	}
	if err := db.evaluateProcedureCallArgs(ctx, stmt, proc, args, paramMap); err != nil {
		return Result{}, nil, nil, nil, err
	}
	// A SET sql_mode in the body is the routine's own: MySQL gives the
	// caller its sql_mode back when the routine returns.
	// The body runs under the procedure's creation sql_mode, as in MySQL;
	// its arguments were evaluated under the caller's above.
	if sess := sessionFrom(ctx); sess != nil {
		defer sess.saveSQLMode()()
		sess.enterRoutineSQLMode(proc.SQLMode)
	}

	// The body runs in a routine executor (routine_exec.go) whose outer
	// scope holds the parameters.
	exec := &routineExec{db: db, ctx: ctx, capture: captureResultRows}
	params := &routineScope{vars: map[string]*routineVar{}, cursors: map[string]*routineCursor{}}
	for _, param := range proc.Params {
		if param == nil {
			continue
		}
		// Parameters have their declared types, as in MySQL: an IN or
		// INOUT argument is converted (2.4 for an INT is 2, 'abc' for a
		// VARCHAR(2) fails with 1406), an OUT parameter starts NULL
		// whatever the caller's variable holds, and SET keeps the type.
		v := paramMap[param.Name]
		if param.Mode == query.TokenOut {
			v = nil
		}
		fitted, err := fitRoutineValue(v, param.TypeText, param.Name)
		if err != nil {
			return Result{}, nil, nil, nil, err
		}
		params.vars[strings.ToLower(param.Name)] = &routineVar{value: fitted, typ: param.TypeText}
	}
	exec.scopes = []*routineScope{params}
	err = exec.runBlock(proc.Body, "")
	if err != nil {
		var ret *routineReturn
		if errors.As(err, &ret) {
			err = fmt.Errorf("RETURN is only allowed in a FUNCTION")
		}
		if exec.rows != nil {
			if captureResultRows && len(callers) == 0 {
				// The result sets sent before the error go to the client
				// first, as MySQL sends them (CallResultsError).
				exec.rows.call = true
				return Result{}, nil, nil, nil, &CallResultsError{Err: err, Rows: exec.rows}
			}
			_ = exec.rows.Close()
		}
		return Result{}, nil, nil, nil, err
	}
	for name := range paramMap {
		paramMap[name] = params.vars[strings.ToLower(name)].value
	}
	// OUT and INOUT parameters write back to the user variables given for
	// them (CALL p(1, @r); SELECT @r).
	if sess := sessionFrom(ctx); sess != nil {
		for i, param := range proc.Params {
			if param == nil || (param.Mode != query.TokenOut && param.Mode != query.TokenInout) || i >= len(stmt.Args) {
				continue
			}
			if v := stmt.Args[i].Var; v != "" && stmt.Args[i].Name == "" {
				// A DECIMAL(p,s) parameter keeps its scale: @r prints 7.00.
				scale := -1
				if s, ok := decimalTypeScale(param.TypeText); ok {
					scale = s
				}
				sess.SetUserVariableScaled(v[1:], paramMap[param.Name], scale)
			}
		}
	}
	totalRowsAffected, resultRows := exec.affected, exec.rows
	_ = paramDefs

	outColumns, outValues := procedureOutputValues(proc.Params, paramMap)
	return Result{RowsAffected: totalRowsAffected}, resultRows, outColumns, outValues, nil
}

func (db *DB) evaluateProcedureCallArgs(ctx context.Context, stmt *query.CallProcedureStmt, proc *query.CreateProcedureStmt, args []interface{}, paramMap map[string]interface{}) error {
	callArgs := stmt.Args
	if len(callArgs) == 0 && len(stmt.Params) > 0 {
		callArgs = make([]query.CallArg, len(stmt.Params))
		for i, paramExpr := range stmt.Params {
			callArgs[i] = query.CallArg{Expr: paramExpr}
		}
	}
	if len(callArgs) == 0 && len(args) > 0 {
		if len(args) != len(proc.Params) {
			return fmt.Errorf("Incorrect number of arguments for PROCEDURE %s; expected %d, got %d", stmt.Name, len(proc.Params), len(args)) //nolint:staticcheck // MySQL's message (1318)
		}
		for i, param := range proc.Params {
			paramMap[param.Name] = args[i]
		}
		return nil
	}
	if len(callArgs) != len(proc.Params) {
		return fmt.Errorf("Incorrect number of arguments for PROCEDURE %s; expected %d, got %d", stmt.Name, len(proc.Params), len(callArgs)) //nolint:staticcheck // MySQL's message (1318)
	}

	procParamByName := make(map[string]*query.ParamDef, len(proc.Params))
	for _, param := range proc.Params {
		procParamByName[strings.ToLower(param.Name)] = param
	}
	nextPositional := 0
	for _, callArg := range callArgs {
		if callArg.Expr == nil {
			return fmt.Errorf("procedure %s has nil call argument", proc.Name)
		}
		val, err := catalog.EvalExpression(callArg.Expr, args)
		if err != nil {
			// An argument the scalar evaluator cannot compute (a subquery:
			// CALL p((SELECT MAX(id) FROM t))) is evaluated as a SELECT.
			if val, err = db.evalCallArgument(ctx, callArg.Expr, args); err != nil {
				return fmt.Errorf("evaluating procedure argument: %w", err)
			}
		}
		if callArg.Name == "" {
			if nextPositional >= len(proc.Params) {
				return fmt.Errorf("procedure %s expects %d arguments, got too many positional arguments", proc.Name, len(proc.Params))
			}
			target := proc.Params[nextPositional]
			if _, exists := paramMap[target.Name]; exists {
				return fmt.Errorf("procedure %s argument %s assigned more than once", proc.Name, target.Name)
			}
			paramMap[target.Name] = val
			nextPositional++
			continue
		}

		target := procParamByName[strings.ToLower(strings.TrimSpace(callArg.Name))]
		if target == nil {
			return fmt.Errorf("procedure %s has no parameter named %s", proc.Name, callArg.Name)
		}
		if _, exists := paramMap[target.Name]; exists {
			return fmt.Errorf("procedure %s argument %s assigned more than once", proc.Name, target.Name)
		}
		paramMap[target.Name] = val
	}
	for _, param := range proc.Params {
		if _, exists := paramMap[param.Name]; !exists {
			return fmt.Errorf("procedure %s missing argument %s", proc.Name, param.Name)
		}
	}
	return nil
}

func isProcedureResultStatement(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE,
		*query.ShowTablesStmt, *query.ShowCreateTableStmt, *query.ShowColumnsStmt,
		*query.ShowDatabasesStmt, *query.DescribeStmt, *query.ExplainStmt, *query.ShowInfoStmt,
		*query.TableMaintenanceStmt:
		return true
	default:
		return false
	}
}

func procedureOutputValues(params []*query.ParamDef, paramMap map[string]interface{}) ([]string, []interface{}) {
	var columns []string
	var values []interface{}
	for _, param := range params {
		if param == nil || (param.Mode != query.TokenOut && param.Mode != query.TokenInout) {
			continue
		}
		columns = append(columns, param.Name)
		values = append(values, paramMap[param.Name])
	}
	return columns, values
}

// substituteParamsInStatement returns a copy of stmt with every unqualified
// reference to a procedure parameter or variable replaced by its value,
// anywhere in the statement: subqueries, JOIN conditions, INSERT ... SELECT,
// derived tables. A hand-written walk of WHERE/SET/VALUES left parameters
// inside subqueries as column references (`(SELECT COUNT(*) FROM o WHERE
// o.amt > lim)` failed with "column not found: lim"). As in MySQL, a
// parameter takes precedence over a column of the same name; qualified
// references (o.cid) stay columns.
func substituteParamsInStatement(stmt query.Statement, paramMap map[string]interface{}) query.Statement {
	return catalog.BindRoutineVariables(stmt, lowerParamMap(paramMap))
}

// lowerParamMap keys paramMap by lower-case name: parameter and variable
// names are case-insensitive, as in MySQL.
func lowerParamMap(paramMap map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(paramMap))
	for k, v := range paramMap {
		out[strings.ToLower(k)] = v
	}
	return out
}

// paramLiteral is a parameter value as a literal expression.
func paramLiteral(val interface{}) query.Expression {
	return catalog.RoutineValueLiteral(val)
}

// substituteParamsInExpr returns a copy of expr with parameter references
// replaced by their values (see substituteParamsInStatement).
func substituteParamsInExpr(expr query.Expression, paramMap map[string]interface{}) query.Expression {
	return catalog.BindRoutineExpression(expr, lowerParamMap(paramMap))
}

// evalCallArgument evaluates one CALL argument as SELECT <expr>.
func (db *DB) evalCallArgument(ctx context.Context, e query.Expression, args []interface{}) (interface{}, error) {
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: []query.Expression{e}}, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if len(rows.Columns()) != 1 {
		return nil, fmt.Errorf("Operand should contain 1 column(s)") //nolint:staticcheck // MySQL's message (1241)
	}
	var v interface{}
	if rows.Next() {
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
	}
	return v, nil
}
