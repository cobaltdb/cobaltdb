package query

import (
	"fmt"
	"strings"
)

// RoutineDefinitionError checks a stored program's body as MySQL does when
// it is created (sp_head), so a definition MySQL refuses is not stored:
//   - a variable (1331), condition (1332), cursor (1333) or handler (1413) declared twice in
//     one block, variables or conditions after a cursor or handler (1337),
//     a cursor after a handler (1338);
//   - LEAVE or ITERATE of no enclosing label (ITERATE: of no loop) (1308),
//     a label redefined inside itself (1309);
//   - OPEN, FETCH or CLOSE of an undeclared cursor (1324);
//   - a handler or SIGNAL of SQLSTATE class '00' (1407);
//   - RETURN outside a function (1313); a function without RETURN (1320,
//     named schema.name) or returning a result set (1415).
//
// body is the program's statements; kind is PROCEDURE, FUNCTION or
// TRIGGER (a trigger returns no result set either, 1415).
func RoutineDefinitionError(body []Statement, kind, schema, name string) error {
	isFunction := kind == "FUNCTION"
	v := &routineValidator{isFunction: isFunction, noResults: kind != "PROCEDURE"}
	// An unlabeled BEGIN ... END body is the program's statements; a
	// single statement has no declarations, so both check as a block.
	if err := v.block(body); err != nil {
		return err
	}
	if isFunction && !v.returns {
		return fmt.Errorf("No RETURN found in FUNCTION %s.%s", schema, name) //nolint:staticcheck // MySQL's message (1320)
	}
	return nil
}

type routineLabel struct {
	name string
	loop bool
}

type routineValidator struct {
	isFunction bool
	noResults  bool // a function or trigger: no result sets
	returns    bool
	labels     []routineLabel
	cursors    []map[string]bool // one per enclosing block
}

func (v *routineValidator) cursorDeclared(name string) bool {
	for _, c := range v.cursors {
		if c[strings.ToLower(name)] {
			return true
		}
	}
	return false
}

func (v *routineValidator) pushLabel(name string, loop bool) error {
	if name == "" {
		v.labels = append(v.labels, routineLabel{})
		return nil
	}
	for _, l := range v.labels {
		if strings.EqualFold(l.name, name) {
			return fmt.Errorf("Redefining label %s", name) //nolint:staticcheck // MySQL's message (1309)
		}
	}
	v.labels = append(v.labels, routineLabel{name: name, loop: loop})
	return nil
}

func (v *routineValidator) popLabel() { v.labels = v.labels[:len(v.labels)-1] }

func (v *routineValidator) findLabel(name string, loop bool) bool {
	for i := len(v.labels) - 1; i >= 0; i-- {
		if l := v.labels[i]; l.name != "" && strings.EqualFold(l.name, name) {
			return !loop || l.loop
		}
	}
	return false
}

// block checks one BEGIN ... END block's statements: its declarations
// are scoped to it.
func (v *routineValidator) block(body []Statement) error {
	vars, cursors, handlers, conds := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	v.cursors = append(v.cursors, cursors)
	defer func() { v.cursors = v.cursors[:len(v.cursors)-1] }()
	phase := 0 // 1 after a cursor, 2 after a handler
	for _, st := range body {
		switch x := st.(type) {
		case *DeclareVarStmt:
			if phase > 0 {
				return fmt.Errorf("Variable or condition declaration after cursor or handler declaration") //nolint:staticcheck // MySQL's message (1337)
			}
			for _, n := range x.Names {
				if vars[strings.ToLower(n)] {
					return fmt.Errorf("Duplicate variable: %s", n) //nolint:staticcheck // MySQL's message (1331)
				}
				vars[strings.ToLower(n)] = true
			}
			continue
		case *BlockStmt:
			if x.Condition != "" {
				if phase > 0 {
					return fmt.Errorf("Variable or condition declaration after cursor or handler declaration") //nolint:staticcheck // MySQL's message (1337)
				}
				if conds[strings.ToLower(x.Condition)] {
					return fmt.Errorf("Duplicate condition: %s", x.Condition) //nolint:staticcheck // MySQL's message (1332)
				}
				conds[strings.ToLower(x.Condition)] = true
				continue
			}
		case *DeclareCursorStmt:
			if phase > 1 {
				return fmt.Errorf("Cursor declaration after handler declaration") //nolint:staticcheck // MySQL's message (1338)
			}
			if cursors[strings.ToLower(x.Name)] {
				return fmt.Errorf("Duplicate cursor: %s", x.Name) //nolint:staticcheck // MySQL's message (1333)
			}
			cursors[strings.ToLower(x.Name)] = true
			phase = 1
			if err := v.queryResult(x.Query, true); err != nil {
				return err
			}
			continue
		case *DeclareHandlerStmt:
			phase = 2
			for _, c := range x.Conditions {
				key := strings.ToUpper(c)
				if handlers[key] {
					return fmt.Errorf("Duplicate handler declared in the same block") //nolint:staticcheck // MySQL's message (1413)
				}
				handlers[key] = true
				if state, ok := strings.CutPrefix(c, "SQLSTATE:"); ok && badSQLState(state) {
					return fmt.Errorf("Bad SQLSTATE: '%s'", state) //nolint:staticcheck // MySQL's message (1407)
				}
			}
			// A handler's body sees none of the block's labels.
			saved := v.labels
			v.labels = nil
			err := v.stmt(x.Body)
			v.labels = saved
			if err != nil {
				return err
			}
			continue
		}
		if err := v.stmt(st); err != nil {
			return err
		}
	}
	return nil
}

// list checks statements that are not a block of their own (IF, CASE and
// loop bodies, a program's single statement).
func (v *routineValidator) list(body []Statement) error {
	for _, st := range body {
		if err := v.stmt(st); err != nil {
			return err
		}
	}
	return nil
}

func (v *routineValidator) stmt(st Statement) error {
	switch x := st.(type) {
	case nil:
		return nil
	case *BlockStmt:
		if x.Condition != "" {
			return nil
		}
		if err := v.pushLabel(x.Label, false); err != nil {
			return err
		}
		defer v.popLabel()
		return v.block(x.Body)
	case *WhileStmt:
		if err := v.pushLabel(x.Label, true); err != nil {
			return err
		}
		defer v.popLabel()
		return v.list(x.Body)
	case *RepeatStmt:
		if err := v.pushLabel(x.Label, true); err != nil {
			return err
		}
		defer v.popLabel()
		return v.list(x.Body)
	case *LoopStmt:
		if err := v.pushLabel(x.Label, true); err != nil {
			return err
		}
		defer v.popLabel()
		return v.list(x.Body)
	case *IfStmt:
		for _, b := range x.Bodies {
			if err := v.list(b); err != nil {
				return err
			}
		}
		return v.list(x.Else)
	case *CaseStmt:
		for _, b := range x.Bodies {
			if err := v.list(b); err != nil {
				return err
			}
		}
		return v.list(x.Else)
	case *LeaveStmt:
		if !v.findLabel(x.Label, false) {
			return fmt.Errorf("LEAVE with no matching label: %s", x.Label) //nolint:staticcheck // MySQL's message (1308)
		}
	case *IterateStmt:
		if !v.findLabel(x.Label, true) {
			return fmt.Errorf("ITERATE with no matching label: %s", x.Label) //nolint:staticcheck // MySQL's message (1308)
		}
	case *ReturnStmt:
		if !v.isFunction {
			return fmt.Errorf("RETURN is only allowed in a FUNCTION") //nolint:staticcheck // MySQL's message (1313)
		}
		v.returns = true
	case *OpenCursorStmt:
		return v.cursor(x.Name)
	case *FetchCursorStmt:
		if err := v.cursor(x.Name); err != nil {
			return err
		}
		return x.IntoError
	case *CloseCursorStmt:
		return v.cursor(x.Name)
	case *SignalStmt:
		if x.SQLState != "" && badSQLState(x.SQLState) {
			return fmt.Errorf("Bad SQLSTATE: '%s'", x.SQLState) //nolint:staticcheck // MySQL's message (1407)
		}
	case *SelectStmt, *UnionStmt, *SelectStmtWithCTE:
		return v.queryResult(st, false)
	}
	return v.restricted(st)
}

// restricted refuses the statements MySQL does not take in a stored
// program: LOCK, UNLOCK, LOAD DATA, USE and CHECK anywhere (1314), and in a
// function or trigger statements that commit (1422), dynamic SQL and FLUSH
// (1336), SET autocommit (1445) and statements returning a result set
// (1415).
func (v *routineValidator) restricted(st Statement) error {
	notInProcedure := func(what string) error {
		return fmt.Errorf("%s is not allowed in stored procedures", what) //nolint:staticcheck // MySQL's message (1314)
	}
	switch x := st.(type) {
	case *LockTablesStmt:
		if x.Unlock {
			return notInProcedure("UNLOCK")
		}
		if !x.Global {
			return notInProcedure("LOCK")
		}
	case *LoadDataStmt:
		return notInProcedure("LOAD DATA")
	case *UseStmt:
		return notInProcedure("USE")
	case *TableMaintenanceStmt:
		if strings.EqualFold(x.Op, "CHECK") {
			return notInProcedure("CHECK")
		}
	}
	if !v.noResults {
		return nil
	}
	if routineImplicitCommit(st) {
		return fmt.Errorf("Explicit or implicit commit is not allowed in stored function or trigger.") //nolint:staticcheck // MySQL's message (1422)
	}
	switch x := st.(type) {
	case *PrepareStmt, *ExecutePreparedStmt, *DeallocatePrepareStmt:
		return fmt.Errorf("Dynamic SQL is not allowed in stored function or trigger") //nolint:staticcheck // MySQL's message (1336)
	case *FlushStmt:
		if !x.Instance {
			return fmt.Errorf("FLUSH is not allowed in stored function or trigger") //nolint:staticcheck // MySQL's message (1336)
		}
	case *LockTablesStmt:
		// FLUSH TABLES WITH READ LOCK
		return fmt.Errorf("FLUSH is not allowed in stored function or trigger") //nolint:staticcheck // MySQL's message (1336)
	case *SetVarStmt:
		names := []string{x.Variable}
		for _, a := range x.Assignments {
			names = append(names, a.Name)
		}
		for _, n := range names {
			n = strings.ToLower(strings.TrimLeft(n, "@"))
			n = strings.TrimPrefix(strings.TrimPrefix(n, "session."), "local.")
			if n == "autocommit" {
				return fmt.Errorf("Not allowed to set autocommit from a stored function or trigger") //nolint:staticcheck // MySQL's message (1445)
			}
		}
	case *ShowTablesStmt, *ShowCreateTableStmt, *ShowColumnsStmt, *ShowDatabasesStmt, *ShowIndexStmt,
		*ShowInfoStmt, *DescribeStmt, *ExplainStmt, *TableMaintenanceStmt:
		return v.queryResult(st, false)
	}
	return nil
}

// routineImplicitCommit reports a statement that commits the transaction
// (MySQL's implicit-commit list), which functions and triggers refuse.
func routineImplicitCommit(st Statement) bool {
	switch s := st.(type) {
	case *CreateTableStmt:
		return !s.Temporary
	case *DropTableStmt:
		return !s.Temporary
	case *CreateViewStmt:
		return !s.Temporary
	case *RollbackStmt:
		return s.ToSavepoint == ""
	case *DeleteStmt:
		return s.Truncate
	case *BeginStmt, *CommitStmt, *AlterTableStmt, *CreateIndexStmt, *DropIndexStmt, *DropViewStmt,
		*CreateProcedureStmt, *DropProcedureStmt, *AlterRoutineStmt, *CreateTriggerStmt, *DropTriggerStmt,
		*CreateEventStmt, *AlterEventStmt, *DropEventStmt,
		*CreateDatabaseStmt, *AlterDatabaseStmt, *DropDatabaseStmt,
		*CreateFTSIndexStmt, *CreateVectorIndexStmt, *CreateMaterializedViewStmt, *DropMaterializedViewStmt:
		return true
	}
	return false
}

func (v *routineValidator) cursor(name string) error {
	if !v.cursorDeclared(name) {
		return fmt.Errorf("Undefined CURSOR: %s", name) //nolint:staticcheck // MySQL's message (1324)
	}
	return nil
}

// queryResult refuses a function or trigger statement that returns a result set
// (1415): a SELECT without INTO.
func (v *routineValidator) queryResult(st Statement, cursor bool) error {
	if !v.noResults || cursor {
		return nil
	}
	if s, ok := st.(*SelectStmt); ok && (len(s.Into) > 0 || s.Outfile != nil) {
		return nil
	}
	if !v.isFunction {
		return fmt.Errorf("Not allowed to return a result set from a trigger") //nolint:staticcheck // MySQL's message (1415)
	}
	return fmt.Errorf("Not allowed to return a result set from a function") //nolint:staticcheck // MySQL's message (1415)
}

// badSQLState reports an SQLSTATE MySQL refuses in a handler or SIGNAL:
// not five digits or capital letters, or of class '00' (success).
func badSQLState(s string) bool {
	if len(s) != 5 || strings.HasPrefix(s, "00") {
		return true
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9') && !(c >= 'A' && c <= 'Z') {
			return true
		}
	}
	return false
}
