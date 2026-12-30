package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// routineBodySQL terminates each statement, including nested blocks. The
// caller supplies the delimiters for its branch, loop or routine.
func routineBodySQL(body []query.Statement) string {
	var b strings.Builder
	for _, stmt := range body {
		if sql := statementToSQL(stmt); sql != "" {
			b.WriteString(sql)
			b.WriteString("; ")
		}
	}
	return b.String()
}

func routineLabel(label string) string {
	if label == "" {
		return ""
	}
	return query.QuoteIdentifier(label) + ": "
}

func routineStatementSQL(stmt query.Statement) string {
	switch s := stmt.(type) {
	case *query.SetNewStmt:
		items := make([]string, len(s.Columns))
		for i, name := range s.Columns {
			items[i] = "NEW." + query.QuoteIdentifier(name) + " = " + exprToSQL(s.Values[i])
		}
		return "SET " + strings.Join(items, ", ")
	case *query.SetVarStmt:
		if len(s.Assignments) > 0 {
			var items []string
			for _, a := range s.Assignments {
				items = append(items, a.Name+" = "+exprToSQL(a.Value))
			}
			return "SET " + strings.Join(items, ", ")
		}
		if s.Value != "" {
			return "SET " + s.Variable + " = " + s.Value
		}
		return "SET " + s.Variable
	case *query.CallProcedureStmt:
		var args []string
		for _, arg := range s.Args {
			text := exprToSQL(arg.Expr)
			if arg.Name != "" {
				text = query.QuoteIdentifier(arg.Name) + " => " + text
			}
			args = append(args, text)
		}
		if len(s.Args) == 0 {
			for _, expr := range s.Params {
				args = append(args, exprToSQL(expr))
			}
		}
		return "CALL " + sqlName(s.Name) + "(" + strings.Join(args, ", ") + ")"
	case *query.ReturnStmt:
		return "RETURN " + exprToSQL(s.Value)
	case *query.DeclareVarStmt:
		sql := "DECLARE " + sqlNames(s.Names) + " " + s.Type
		if s.Default != nil {
			sql += " DEFAULT " + exprToSQL(s.Default)
		}
		return sql
	case *query.DeclareCursorStmt:
		return "DECLARE " + query.QuoteIdentifier(s.Name) + " CURSOR FOR " + statementToSQL(s.Query)
	case *query.OpenCursorStmt:
		return "OPEN " + query.QuoteIdentifier(s.Name)
	case *query.FetchCursorStmt:
		return "FETCH " + query.QuoteIdentifier(s.Name) + " INTO " + sqlNames(s.Into)
	case *query.CloseCursorStmt:
		return "CLOSE " + query.QuoteIdentifier(s.Name)
	case *query.DeclareHandlerStmt:
		action := "CONTINUE"
		if s.Exit {
			action = "EXIT"
		}
		var conditions []string
		for _, c := range s.Conditions {
			if state, ok := strings.CutPrefix(c, "SQLSTATE:"); ok {
				c = "SQLSTATE '" + sqlStringEscaper.Replace(state) + "'"
			}
			conditions = append(conditions, strings.TrimPrefix(c, "ERRNO:"))
		}
		return "DECLARE " + action + " HANDLER FOR " + strings.Join(conditions, ", ") + " " + statementToSQL(s.Body)
	case *query.SignalStmt:
		sql := "SIGNAL"
		if s.Resignal {
			sql = "RESIGNAL"
		}
		if s.SQLState != "" {
			sql += " SQLSTATE '" + sqlStringEscaper.Replace(s.SQLState) + "'"
		}
		var items []string
		if s.Message != nil {
			items = append(items, "MESSAGE_TEXT = "+exprToSQL(s.Message))
		}
		if s.Errno != nil {
			items = append(items, "MYSQL_ERRNO = "+exprToSQL(s.Errno))
		}
		if len(items) > 0 {
			sql += " SET " + strings.Join(items, ", ")
		}
		return sql
	case *query.GetDiagnosticsStmt:
		sql := "GET "
		if s.Stacked {
			sql += "STACKED "
		}
		sql += "DIAGNOSTICS "
		if s.Condition != nil {
			sql += "CONDITION " + exprToSQL(s.Condition) + " "
		}
		var items []string
		for _, item := range s.Items {
			items = append(items, item.Target+" = "+item.Item)
		}
		return sql + strings.Join(items, ", ")
	case *query.BlockStmt:
		if s.Condition != "" {
			return ""
		} // Handlers already carry the resolved condition.
		return routineLabel(s.Label) + "BEGIN " + routineBodySQL(s.Body) + "END"
	case *query.IfStmt:
		var b strings.Builder
		for i, cond := range s.Conds {
			if i > 0 {
				b.WriteString("ELSE")
			}
			b.WriteString("IF " + exprToSQL(cond) + " THEN " + routineBodySQL(s.Bodies[i]))
		}
		if len(s.Else) > 0 {
			b.WriteString("ELSE " + routineBodySQL(s.Else))
		}
		return b.String() + "END IF"
	case *query.CaseStmt:
		var b strings.Builder
		b.WriteString("CASE ")
		if s.Value != nil {
			b.WriteString(exprToSQL(s.Value) + " ")
		}
		for i, cond := range s.Whens {
			b.WriteString("WHEN " + exprToSQL(cond) + " THEN " + routineBodySQL(s.Bodies[i]))
		}
		if s.HasElse {
			b.WriteString("ELSE " + routineBodySQL(s.Else))
		}
		return b.String() + "END CASE"
	case *query.WhileStmt:
		return routineLabel(s.Label) + "WHILE " + exprToSQL(s.Cond) + " DO " + routineBodySQL(s.Body) + "END WHILE"
	case *query.RepeatStmt:
		return routineLabel(s.Label) + "REPEAT " + routineBodySQL(s.Body) + "UNTIL " + exprToSQL(s.Until) + " END REPEAT"
	case *query.LoopStmt:
		return routineLabel(s.Label) + "LOOP " + routineBodySQL(s.Body) + "END LOOP"
	case *query.LeaveStmt:
		return "LEAVE " + query.QuoteIdentifier(s.Label)
	case *query.IterateStmt:
		return "ITERATE " + query.QuoteIdentifier(s.Label)
	default:
		return ""
	}
}
