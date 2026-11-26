package query

import "reflect"

// RoutineAccess reports whether stmt creates, changes, drops or calls a
// stored program (procedure, function, trigger, event) and whether a body
// it defines holds a statement RequiredTableAccess keeps for
// administrators (SELECT ... INTO OUTFILE, foreign tables, policies, ...).
//
// Program bodies run inside the engine without per-statement checks, so
// protocols allow these statements only to administrators and to users
// holding every privilege on every table (GRANT ALL ON *), who could run
// the body's statements anyway, and to those only when the body needs no
// administrator. Migration tools (Flyway, Liquibase) create procedures and
// triggers as the application's account.
func RoutineAccess(stmt Statement) (routine, bodyAdminOnly bool) {
	var bodies [][]Statement
	switch s := stmt.(type) {
	case *CreateProcedureStmt:
		bodies = append(bodies, s.Body)
	case *CreateTriggerStmt:
		bodies = append(bodies, s.Body)
	case *CreateEventStmt:
		bodies = append(bodies, s.Body)
	case *AlterEventStmt:
		bodies = append(bodies, s.Body)
	case *DropProcedureStmt, *DropTriggerStmt, *DropEventStmt, *AlterRoutineStmt, *CallProcedureStmt:
	default:
		return false, false
	}
	for _, body := range bodies {
		for _, st := range body {
			if routineBodyNeedsAdmin(reflect.ValueOf(st), 0) {
				return true, true
			}
		}
	}
	return true, false
}

var statementType = reflect.TypeOf((*Statement)(nil)).Elem()

// routineBodyNeedsAdmin walks v (a body statement and what it nests) and
// reports an administrator-only statement. Control statements (blocks,
// loops, IF, DECLARE, SET, SIGNAL, cursors, ...) are walked into, not
// checked themselves.
func routineBodyNeedsAdmin(v reflect.Value, depth int) bool {
	if depth > 400 || !v.IsValid() {
		return depth > 400 // too deep to tell: refused
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return false
		}
		if v.Type().Implements(statementType) {
			if st, ok := v.Interface().(Statement); ok && !routineControlStatement(st) {
				if _, adminOnly, _ := RequiredTableAccess(st); adminOnly {
					return true
				}
			}
		}
		return routineBodyNeedsAdmin(v.Elem(), depth+1)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() && routineBodyNeedsAdmin(v.Field(i), depth+1) {
				return true
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if routineBodyNeedsAdmin(v.Index(i), depth+1) {
				return true
			}
		}
	}
	return false
}

// routineControlStatement reports a statement of a program body's own
// language, which reads or writes no table by itself.
func routineControlStatement(st Statement) bool {
	switch st.(type) {
	case *BlockStmt, *IfStmt, *WhileStmt, *RepeatStmt, *LoopStmt, *LeaveStmt, *IterateStmt,
		*ReturnStmt, *CaseStmt, *DeclareVarStmt, *DeclareCursorStmt, *DeclareHandlerStmt,
		*OpenCursorStmt, *FetchCursorStmt, *CloseCursorStmt, *SetNewStmt, *SignalStmt,
		*GetDiagnosticsStmt, *SetVarStmt, *CallProcedureStmt,
		*BeginStmt, *CommitStmt, *RollbackStmt, *SavepointStmt, *ReleaseSavepointStmt:
		return true
	}
	return false
}
