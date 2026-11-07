package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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
		return resultRows, nil
	}
	if len(columns) == 0 {
		return &Rows{columns: []string{}, rows: [][]interface{}{}}, nil
	}
	return &Rows{columns: columns, rows: [][]interface{}{values}}, nil
}

func (db *DB) runCallProcedure(ctx context.Context, stmt *query.CallProcedureStmt, args []interface{}, captureResultRows bool) (Result, *Rows, []string, []interface{}, error) {
	// Get the procedure from catalog
	proc, err := db.catalog.GetProcedure(stmt.Name)
	if err != nil {
		return Result{}, nil, nil, nil, err
	}

	// Map procedure parameters to call arguments
	paramMap := make(map[string]interface{})
	paramDefs := make(map[string]*query.ParamDef)
	for _, param := range proc.Params {
		paramDefs[param.Name] = param
	}
	if err := evaluateProcedureCallArgs(stmt, proc, args, paramMap); err != nil {
		return Result{}, nil, nil, nil, err
	}

	var totalRowsAffected int64
	var resultRows *Rows
	for _, bodyStmt := range proc.Body {
		if setStmt, ok := bodyStmt.(*query.SetVarStmt); ok && isProcedureOutputParam(setStmt.Variable, paramDefs) {
			val, err := evalProcedureSetValue(setStmt.Value, paramMap)
			if err != nil {
				return Result{}, nil, nil, nil, fmt.Errorf("setting OUT parameter %s: %w", setStmt.Variable, err)
			}
			paramMap[strings.TrimSpace(setStmt.Variable)] = val
			continue
		}
		if captureResultRows && isProcedureResultStatement(bodyStmt) {
			substitutedStmt := substituteParamsInStatement(bodyStmt, paramMap)
			rows, err := db.query(ctx, "", substitutedStmt, nil)
			if err != nil {
				return Result{}, nil, nil, nil, err
			}
			if resultRows != nil {
				_ = resultRows.Close()
			}
			resultRows = rows
			continue
		}
		result, err := db.executeWithParams(ctx, bodyStmt, paramMap)
		if err != nil {
			if resultRows != nil {
				_ = resultRows.Close()
			}
			return Result{}, nil, nil, nil, err
		}
		totalRowsAffected += result.RowsAffected
	}

	outColumns, outValues := procedureOutputValues(proc.Params, paramMap)
	return Result{RowsAffected: totalRowsAffected}, resultRows, outColumns, outValues, nil
}

func evaluateProcedureCallArgs(stmt *query.CallProcedureStmt, proc *query.CreateProcedureStmt, args []interface{}, paramMap map[string]interface{}) error {
	callArgs := stmt.Args
	if len(callArgs) == 0 && len(stmt.Params) > 0 {
		callArgs = make([]query.CallArg, len(stmt.Params))
		for i, paramExpr := range stmt.Params {
			callArgs[i] = query.CallArg{Expr: paramExpr}
		}
	}
	if len(callArgs) == 0 && len(args) > 0 {
		if len(args) != len(proc.Params) {
			return fmt.Errorf("procedure %s expects %d arguments, got %d", proc.Name, len(proc.Params), len(args))
		}
		for i, param := range proc.Params {
			paramMap[param.Name] = args[i]
		}
		return nil
	}
	if len(callArgs) != len(proc.Params) {
		return fmt.Errorf("procedure %s expects %d arguments, got %d", proc.Name, len(proc.Params), len(callArgs))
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
			return fmt.Errorf("evaluating procedure argument: %w", err)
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

func isProcedureOutputParam(name string, params map[string]*query.ParamDef) bool {
	param := params[strings.TrimSpace(name)]
	if param == nil {
		return false
	}
	return param.Mode == query.TokenOut || param.Mode == query.TokenInout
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

func evalProcedureSetValue(valueSQL string, paramMap map[string]interface{}) (interface{}, error) {
	valueSQL = strings.TrimSpace(valueSQL)
	if valueSQL == "" {
		return nil, errors.New("empty SET value")
	}
	stmt, err := query.Parse("SELECT " + valueSQL)
	if err != nil {
		return nil, err
	}
	selectStmt, ok := stmt.(*query.SelectStmt)
	if !ok || len(selectStmt.Columns) == 0 {
		return nil, fmt.Errorf("SET value did not parse as a scalar expression")
	}
	expr := substituteParamsInExpr(selectStmt.Columns[0], paramMap)
	return catalog.EvalExpression(expr, nil)
}

// executeWithParams executes a statement with parameter substitution
func (db *DB) executeWithParams(ctx context.Context, stmt query.Statement, paramMap map[string]interface{}) (Result, error) {
	// Substitute parameters in the statement
	substitutedStmt := substituteParamsInStatement(stmt, paramMap)

	// Execute the statement (with no additional args since params are substituted)
	return db.execute(ctx, "", substitutedStmt, nil)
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
	if stmt == nil || len(paramMap) == 0 {
		return stmt
	}
	cloned := query.CloneStatement(stmt)
	if cloned == nil {
		return stmt
	}
	if !replaceParamIdentifiers(reflect.ValueOf(cloned), lowerParamMap(paramMap)) {
		return stmt // nothing to substitute: keep the (cacheable) original
	}
	return cloned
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

var expressionType = reflect.TypeOf((*query.Expression)(nil)).Elem()

// replaceParamIdentifiers replaces, in place, every *query.Identifier held
// in an Expression-typed field or slice element whose name is a parameter
// with the parameter's value as a literal, reporting whether it replaced
// any.
func replaceParamIdentifiers(v reflect.Value, params map[string]interface{}) bool {
	changed := false
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return false
		}
		if id, ok := v.Interface().(*query.Identifier); ok {
			if val, isParam := params[strings.ToLower(id.Name)]; isParam && v.CanSet() && v.Type() == expressionType {
				v.Set(reflect.ValueOf(paramLiteral(val)))
				return true
			}
			return false
		}
		return replaceParamIdentifiers(v.Elem(), params)
	case reflect.Pointer:
		if !v.IsNil() {
			return replaceParamIdentifiers(v.Elem(), params)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() && replaceParamIdentifiers(v.Field(i), params) {
				changed = true
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if replaceParamIdentifiers(v.Index(i), params) {
				changed = true
			}
		}
	}
	return changed
}

// paramLiteral is a parameter value as a literal expression; integers keep
// their digits (Raw) so values past 2^53 are not rounded through float64.
func paramLiteral(val interface{}) query.Expression {
	switch v := val.(type) {
	case string:
		return &query.StringLiteral{Value: v}
	case int:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.Itoa(v)}
	case int64:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(v, 10)}
	case float64:
		return &query.NumberLiteral{Value: v}
	case bool:
		return &query.BooleanLiteral{Value: v}
	case nil:
		return &query.NullLiteral{}
	default:
		return &query.StringLiteral{Value: catalog.ValueToStringKey(v)}
	}
}

// substituteParamsInExpr returns a copy of expr with parameter references
// replaced by their values (see substituteParamsInStatement).
func substituteParamsInExpr(expr query.Expression, paramMap map[string]interface{}) query.Expression {
	if expr == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(expr)}
	replaceParamIdentifiers(reflect.ValueOf(&holder).Elem(), lowerParamMap(paramMap))
	return holder.E
}
