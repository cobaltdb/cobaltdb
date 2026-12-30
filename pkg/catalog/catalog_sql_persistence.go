package catalog

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func decodePersistedSQLDef(keyStr string, prefix string, value []byte) (persistedSQLDef, error) {
	var def persistedSQLDef
	if err := json.Unmarshal(value, &def); err != nil {
		return persistedSQLDef{}, err
	}
	if def.Name == "" {
		def.Name = strings.TrimPrefix(keyStr, prefix)
	}
	def.SQL = strings.TrimSpace(def.SQL)
	return def, nil
}

func createViewSQL(name string, stmt *query.SelectStmt) string {
	return "CREATE VIEW " + query.QuoteIdentifier(name) + " AS " + selectStmtToSQL(stmt)
}

func createMaterializedViewSQL(name string, stmt *query.SelectStmt) string {
	return "CREATE MATERIALIZED VIEW " + query.QuoteIdentifier(name) + " AS " + selectStmtToSQL(stmt)
}

func createTriggerSQL(stmt *query.CreateTriggerStmt) string {
	if stmt == nil {
		return ""
	}
	var parts []string
	parts = append(parts, "CREATE TRIGGER", sqlName(stmt.Name), stmt.Time, stmt.Event, "ON", sqlName(stmt.Table))
	if stmt.Order != "" {
		parts = append(parts, stmt.Order, query.QuoteIdentifier(stmt.OrderTrigger))
	}
	if stmt.Condition != nil {
		parts = append(parts, "WHEN", exprToSQL(stmt.Condition))
	}
	return strings.Join(parts, " ") + " BEGIN " + routineBodySQL(stmt.Body) + "END"
}

func createProcedureSQL(stmt *query.CreateProcedureStmt) string {
	if stmt == nil {
		return ""
	}
	params := make([]string, 0, len(stmt.Params))
	for _, param := range stmt.Params {
		if param == nil {
			continue
		}
		typ := param.TypeText
		if typ == "" {
			typ = procedureParamTypeSQL(param.Type)
		}
		arg := query.QuoteIdentifier(param.Name) + " " + typ
		if !stmt.IsFunction {
			arg = procedureParamModeSQL(param.Mode) + " " + arg
		}
		params = append(params, arg)
	}
	sig := sqlName(stmt.Name) + "(" + strings.Join(params, ", ") + ")"
	if stmt.IsFunction {
		sig = "CREATE FUNCTION " + sig + " RETURNS " + stmt.ReturnType
		if stmt.Return != nil {
			return sig + " RETURN " + exprToSQL(stmt.Return)
		}
	} else {
		sig = "CREATE PROCEDURE " + sig
	}
	return sig + " BEGIN " + routineBodySQL(stmt.Body) + "END"
}

func procedureParamModeSQL(tt query.TokenType) string {
	switch tt {
	case query.TokenOut:
		return "OUT"
	case query.TokenInout:
		return "INOUT"
	default:
		return "IN"
	}
}

func procedureParamTypeSQL(tt query.TokenType) string {
	switch tt {
	case query.TokenInteger:
		return "INTEGER"
	case query.TokenText:
		return "TEXT"
	case query.TokenReal:
		return "REAL"
	case query.TokenBlob:
		return "BLOB"
	case query.TokenBoolean:
		return "BOOLEAN"
	case query.TokenJSON:
		return "JSON"
	case query.TokenDate:
		return "DATE"
	case query.TokenTimestamp:
		return "TIMESTAMP"
	case query.TokenDatetime:
		return "DATETIME"
	default:
		return "TEXT"
	}
}

func statementToSQL(stmt query.Statement) string {
	switch s := stmt.(type) {
	case *query.SelectStmtWithCTE:
		return withSQL(s) + selectStmtToSQL(s.Select)
	case *query.SelectStmt:
		return selectStmtToSQL(s)
	case *query.InsertStmt:
		return insertStmtToSQL(s)
	case *query.UpdateStmt:
		return updateStmtToSQL(s)
	case *query.DeleteStmt:
		return deleteStmtToSQL(s)
	case *query.UnionStmt:
		return setOpToSQL(s)
	default:
		return routineStatementSQL(stmt)
	}
}

// setOpToSQL writes a UNION/INTERSECT/EXCEPT (views keep one as
// SELECT * FROM (<set operation>)).
func setOpToSQL(s *query.UnionStmt) string {
	op := " UNION "
	switch s.Op {
	case query.SetOpIntersect:
		op = " INTERSECT "
	case query.SetOpExcept:
		op = " EXCEPT "
	}
	if s.All {
		op += "ALL "
	}
	sql := statementToSQL(s.Left) + op + statementToSQL(s.Right)
	return sql + orderLimitSQL(s.OrderBy, s.Limit, s.Offset)
}

func orderLimitSQL(orderBy []*query.OrderByExpr, limit, offset query.Expression) string {
	var parts []string
	if len(orderBy) > 0 {
		order := make([]string, 0, len(orderBy))
		for _, ob := range orderBy {
			if ob == nil {
				continue
			}
			item := exprToSQL(ob.Expr)
			if ob.Desc {
				item += " DESC"
			}
			if ob.NullsSpecified {
				if ob.NullsFirst {
					item += " NULLS FIRST"
				} else {
					item += " NULLS LAST"
				}
			}
			order = append(order, item)
		}
		parts = append(parts, "ORDER BY", strings.Join(order, ", "))
	}
	if limit != nil {
		parts = append(parts, "LIMIT", exprToSQL(limit))
	}
	if offset != nil {
		parts = append(parts, "OFFSET", exprToSQL(offset))
	}
	if len(parts) == 0 {
		return ""
	}
	return " " + strings.Join(parts, " ")
}

func selectStmtToSQL(stmt *query.SelectStmt) string {
	if stmt == nil {
		return "SELECT 1"
	}
	var parts []string
	parts = append(parts, "SELECT")
	if stmt.CalcFoundRows {
		parts = append(parts, "SQL_CALC_FOUND_ROWS")
	}
	if stmt.Distinct {
		parts = append(parts, "DISTINCT")
	}
	parts = append(parts, exprListSQL(stmt.Columns))
	if len(stmt.Into) > 0 {
		parts = append(parts, "INTO", strings.Join(stmt.Into, ", "))
	}
	if stmt.From != nil {
		parts = append(parts, "FROM", tableRefToSQL(stmt.From))
	}
	for _, join := range stmt.Joins {
		parts = append(parts, joinClauseToSQL(join))
	}
	if stmt.AsOf != nil {
		parts = append(parts, "AS OF")
		if stmt.AsOf.IsSystem {
			parts = append(parts, "SYSTEM TIME")
		}
		parts = append(parts, exprToSQL(stmt.AsOf.Timestamp))
	}
	if stmt.Where != nil {
		parts = append(parts, "WHERE", exprToSQL(stmt.Where))
	}
	if len(stmt.GroupBy) > 0 {
		parts = append(parts, "GROUP BY", exprListSQL(stmt.GroupBy))
		if stmt.Rollup {
			parts = append(parts, "WITH ROLLUP")
		}
	}
	if stmt.Having != nil {
		parts = append(parts, "HAVING", exprToSQL(stmt.Having))
	}
	sql := strings.Join(parts, " ") + orderLimitSQL(stmt.OrderBy, stmt.Limit, stmt.Offset)
	if lock := stmt.Locking; lock != nil {
		sql += " FOR " + lock.Mode
		if len(lock.Targets) > 0 {
			sql += " OF " + sqlNames(lock.Targets)
		}
		if lock.WaitPolicy != "" {
			sql += " " + lock.WaitPolicy
		}
		if lock.WaitValue != nil {
			sql += " " + exprToSQL(lock.WaitValue)
		}
	}
	return sql
}

func insertStmtToSQL(stmt *query.InsertStmt) string {
	if stmt == nil {
		return ""
	}
	var parts []string
	if stmt.Delayed == "REPLACE" {
		parts = append(parts, "REPLACE DELAYED")
	} else {
		parts = append(parts, "INSERT")
		if stmt.Delayed != "" {
			parts = append(parts, "DELAYED")
		}
		switch stmt.ConflictAction {
		case query.ConflictReplace:
			parts = append(parts, "OR REPLACE")
		case query.ConflictIgnore:
			if stmt.OnConflict == nil || stmt.OnConflict.DuplicateKey {
				parts = append(parts, "OR IGNORE")
			}
		case query.ConflictRollback:
			parts = append(parts, "OR ROLLBACK")
		}
	}
	parts = append(parts, "INTO", sqlName(stmt.Table)+partitionSQL(stmt.Partitions))
	if len(stmt.Columns) > 0 {
		parts = append(parts, "("+sqlNames(stmt.Columns)+")")
	}
	if stmt.WithSelect != nil {
		parts = append(parts, statementToSQL(stmt.WithSelect))
	} else if stmt.Select != nil {
		parts = append(parts, selectStmtToSQL(stmt.Select))
	} else {
		rows := make([]string, 0, len(stmt.Values))
		for _, row := range stmt.Values {
			rows = append(rows, "("+exprListSQL(row)+")")
		}
		parts = append(parts, "VALUES", strings.Join(rows, ", "))
	}
	if stmt.OnConflict != nil {
		parts = append(parts, conflictSQL(stmt.OnConflict))
	}
	if len(stmt.Returning) > 0 {
		parts = append(parts, "RETURNING", exprListSQL(stmt.Returning))
	}
	return strings.Join(parts, " ")
}

func withSQL(with *query.SelectStmtWithCTE) string {
	if with == nil {
		return ""
	}
	prefix := "WITH "
	if with.IsRecursive {
		prefix += "RECURSIVE "
	}
	var defs []string
	for _, cte := range with.CTEs {
		name := query.QuoteIdentifier(cte.Name)
		if len(cte.Columns) > 0 {
			name += " (" + sqlNames(cte.Columns) + ")"
		}
		defs = append(defs, name+" AS ("+statementToSQL(cte.Query)+")")
	}
	return prefix + strings.Join(defs, ", ") + " "
}

func assignmentsSQL(sets []*query.SetClause) string {
	var items []string
	for _, set := range sets {
		if set == nil {
			continue
		}
		name := query.QuoteIdentifier(set.Column)
		if set.Table != "" {
			name = sqlName(set.Table) + "." + name
		}
		items = append(items, name+" = "+exprToSQL(set.Value))
	}
	return strings.Join(items, ", ")
}

func conflictSQL(c *query.OnConflictClause) string {
	if c.DuplicateKey {
		alias := ""
		if c.RowAlias != "" {
			alias = "AS " + query.QuoteIdentifier(c.RowAlias)
			if len(c.RowColumns) > 0 {
				alias += " (" + sqlNames(c.RowColumns) + ")"
			}
			alias += " "
		}
		return alias + "ON DUPLICATE KEY UPDATE " + assignmentsSQL(c.DoUpdate)
	}
	sql := "ON CONFLICT"
	if len(c.Columns) > 0 {
		sql += " (" + sqlNames(c.Columns) + ")"
	}
	if c.DoUpdate == nil {
		return sql + " DO NOTHING"
	}
	sql += " DO UPDATE SET " + assignmentsSQL(c.DoUpdate)
	if c.Where != nil {
		sql += " WHERE " + exprToSQL(c.Where)
	}
	return sql
}

func updateStmtToSQL(stmt *query.UpdateStmt) string {
	if stmt == nil {
		return ""
	}
	sql := withSQL(stmt.With) + "UPDATE "
	if stmt.Ignore {
		sql += "IGNORE "
	}
	sql += sqlName(stmt.Table) + partitionSQL(stmt.Partitions)
	if stmt.Alias != "" {
		sql += " AS " + query.QuoteIdentifier(stmt.Alias)
	}
	// MySQL joins precede SET. In UPDATE ... FROM the joins belong to FROM.
	if stmt.From == nil {
		for _, j := range stmt.Joins {
			sql += " " + joinClauseToSQL(j)
		}
	}
	sql += " SET " + assignmentsSQL(stmt.Set)
	if stmt.From != nil {
		sql += " FROM " + tableRefToSQL(stmt.From)
		for _, j := range stmt.Joins {
			sql += " " + joinClauseToSQL(j)
		}
	}
	if stmt.Where != nil {
		sql += " WHERE " + exprToSQL(stmt.Where)
	}
	sql += orderLimitSQL(stmt.OrderBy, stmt.Limit, nil)
	if len(stmt.Returning) > 0 {
		sql += " RETURNING " + exprListSQL(stmt.Returning)
	}
	return sql
}

func deleteStmtToSQL(stmt *query.DeleteStmt) string {
	if stmt == nil {
		return ""
	}
	if stmt.Truncate {
		return "TRUNCATE TABLE " + sqlName(stmt.Table)
	}
	sql := withSQL(stmt.With) + "DELETE "
	if stmt.Ignore {
		sql += "IGNORE "
	}
	targeted := len(stmt.Joins) > 0 || len(stmt.ExtraTargets) > 0 || stmt.KeepFrom
	if targeted {
		var targets []string
		if !stmt.KeepFrom {
			name := stmt.Alias
			if name == "" {
				name = stmt.Table
			}
			targets = append(targets, name)
		}
		targets = append(targets, stmt.ExtraTargets...)
		sql += sqlNames(targets) + " "
	}
	sql += "FROM " + sqlName(stmt.Table) + partitionSQL(stmt.Partitions)
	if stmt.Alias != "" {
		sql += " AS " + query.QuoteIdentifier(stmt.Alias)
	}
	// A joined source is also present in Using by pointer. Emit it once,
	// with its join type and condition, rather than as another cross join.
	joined := make(map[*query.TableRef]bool)
	for _, j := range stmt.Joins {
		if j != nil {
			joined[j.Table] = true
		}
	}
	var sources []string
	for _, ref := range stmt.Using {
		if !joined[ref] {
			sources = append(sources, tableRefToSQL(ref))
		}
	}
	if len(sources) > 0 {
		if targeted {
			sql += ", "
		} else {
			sql += " USING "
		}
		sql += strings.Join(sources, ", ")
	}
	for _, j := range stmt.Joins {
		sql += " " + joinClauseToSQL(j)
	}
	if stmt.Where != nil {
		sql += " WHERE " + exprToSQL(stmt.Where)
	}
	sql += orderLimitSQL(stmt.OrderBy, stmt.Limit, nil)
	if len(stmt.Returning) > 0 {
		sql += " RETURNING " + exprListSQL(stmt.Returning)
	}
	return sql
}

func tableRefToSQL(ref *query.TableRef) string {
	if ref == nil {
		return ""
	}
	var sql string
	switch {
	case ref.JoinGroup != nil:
		group := tableRefToSQL(ref.JoinGroup.From)
		for _, j := range ref.JoinGroup.Joins {
			group += " " + joinClauseToSQL(j)
		}
		return "(" + group + ")"
	case ref.Subquery != nil:
		sql = "(" + selectStmtToSQL(ref.Subquery) + ")"
	case ref.SubqueryStmt != nil:
		sql = "(" + statementToSQL(ref.SubqueryStmt) + ")"
	default:
		sql = sqlName(ref.Name) + partitionSQL(ref.Partitions)
	}
	if ref.Lateral {
		sql = "LATERAL " + sql
	}
	if ref.Alias != "" {
		sql += " AS " + query.QuoteIdentifier(ref.Alias)
	}
	if ref.IndexHint != "" {
		sql += " INDEXED BY " + query.QuoteIdentifier(ref.IndexHint)
	}
	if ref.NotIndexed {
		sql += " NOT INDEXED"
	}
	for _, hint := range ref.IndexHints {
		sql += " " + hint.Kind + " INDEX"
		if hint.For != "" {
			sql += " FOR " + hint.For
		}
		sql += " (" + sqlNames(hint.Names) + ")"
	}
	return sql
}

func joinClauseToSQL(join *query.JoinClause) string {
	if join == nil {
		return ""
	}
	if join.Comma || (join.Type == query.TokenJoin && join.Condition == nil && len(join.Using) == 0 && !join.Natural) {
		return ", " + tableRefToSQL(join.Table)
	}
	// The join type keyword must be resolved FIRST and NATURAL prepended
	// afterwards. Prepending before the switch let the switch overwrite the
	// keyword and silently drop NATURAL, which changed a persisted view's
	// join semantics (or made it unparseable) after a save/load round-trip.
	joinType := "JOIN"
	switch join.Type {
	case query.TokenInner:
		joinType = "INNER JOIN"
	case query.TokenLeft:
		joinType = "LEFT JOIN"
	case query.TokenRight:
		joinType = "RIGHT JOIN"
	case query.TokenFull:
		joinType = "FULL JOIN"
	case query.TokenCross:
		joinType = "CROSS JOIN"
	}
	if join.Natural {
		joinType = "NATURAL " + joinType
	}
	parts := []string{joinType, tableRefToSQL(join.Table)}
	if join.Condition != nil {
		parts = append(parts, "ON", exprToSQL(join.Condition))
	}
	if len(join.Using) > 0 {
		parts = append(parts, "USING ("+sqlNames(join.Using)+")")
	}
	return strings.Join(parts, " ")
}

func exprListSQL(exprs []query.Expression) string {
	if len(exprs) == 0 {
		return "*"
	}
	parts := make([]string, 0, len(exprs))
	for _, expr := range exprs {
		parts = append(parts, exprToSQL(expr))
	}
	return strings.Join(parts, ", ")
}

func numberLiteralSQL(n *query.NumberLiteral) string {
	if n.Raw != "" {
		return n.Raw
	}
	if n.Value == float64(int64(n.Value)) {
		return strconv.FormatInt(int64(n.Value), 10)
	}
	return fmt.Sprintf("%v", n.Value)
}

func sqlName(name string) string {
	parts := strings.Split(name, ".")
	for i, s := range parts {
		parts[i] = query.QuoteIdentifier(s)
	}
	return strings.Join(parts, ".")
}

func sqlNames(names []string) string {
	items := make([]string, len(names))
	for i, n := range names {
		items[i] = query.QuoteIdentifier(n)
	}
	return strings.Join(items, ", ")
}

func partitionSQL(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return " PARTITION (" + sqlNames(names) + ")"
}

func filterSQL(filter query.Expression) string {
	if filter == nil {
		return ""
	}
	return " FILTER (WHERE " + exprToSQL(filter) + ")"
}

func functionSQL(e *query.FunctionCall) string {
	args := e.Args
	sep := ""
	if strings.EqualFold(e.Name, "GROUP_CONCAT") && len(args) > 0 {
		if len(args) == 2 {
			sep = " SEPARATOR " + exprToSQL(args[1])
			args = args[:1]
		}
		if list, ok := args[0].(*query.FunctionCall); ok && list.GroupConcatList {
			args = list.Args
		}
	}
	body := ""
	if len(args) > 0 {
		body = exprListSQL(args)
	}
	if e.Distinct {
		body = "DISTINCT " + body
	}
	return e.Name + "(" + body + orderLimitSQL(e.OrderBy, nil, nil) + sep + ")" + filterSQL(e.Filter)
}

func windowSQL(e *query.WindowExpr) string {
	args := ""
	if len(e.Args) > 0 {
		args = exprListSQL(e.Args)
	}
	spec := ""
	if len(e.PartitionBy) > 0 {
		spec = "PARTITION BY " + exprListSQL(e.PartitionBy)
	}
	spec += orderLimitSQL(e.OrderBy, nil, nil)
	if f := e.Frame; f != nil && f.Start != nil {
		spec += " " + f.Mode + " "
		if f.End == nil {
			spec += frameBoundSQL(f.Start)
		} else {
			spec += "BETWEEN " + frameBoundSQL(f.Start) + " AND " + frameBoundSQL(f.End)
		}
	}
	return e.Function + "(" + args + ")" + filterSQL(e.Filter) + " OVER (" + strings.TrimSpace(spec) + ")"
}

func frameBoundSQL(bound *query.WindowFrameBound) string {
	if bound.Type != "PRECEDING" && bound.Type != "FOLLOWING" {
		return strings.ReplaceAll(bound.Type, "_", " ")
	}
	value := strconv.Itoa(bound.Offset)
	if bound.Param != nil {
		value = "?"
	} else if bound.Fraction != 0 {
		value = strconv.FormatFloat(bound.Fraction, 'f', -1, 64)
	}
	if bound.Unit != "" {
		value = "INTERVAL " + value + " " + bound.Unit
	}
	return value + " " + bound.Type
}
