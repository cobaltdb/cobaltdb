package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SHOW statements answered from information_schema. Each becomes a SELECT
// over one of its tables with MySQL's result column names, so LIKE and
// WHERE filter the rows like a query. Unknown SHOW forms used to be parsed
// as SHOW TABLES, so SHOW VARIABLES returned the table list.

// showColumn is one result column: an information_schema column and the
// name SHOW reports it under.
type showColumn struct {
	source, name string
}

// showQuery describes the SELECT behind a SHOW statement.
type showQuery struct {
	table   string           // information_schema table
	columns []showColumn     // result columns, in order
	base    query.Expression // rows the statement covers (nil: all)
	likeCol string           // column LIKE matches, case-insensitively
	orderBy string           // result order (an information_schema column)
}

// runShowQuery runs q with the statement's LIKE pattern or WHERE condition
// (on the result column names).
func (db *DB) runShowQuery(ctx context.Context, q showQuery, like, where query.Expression) (*Rows, error) {
	cols := make([]query.Expression, len(q.columns))
	for i, c := range q.columns {
		cols[i] = &query.AliasExpr{Expr: &query.Identifier{Name: c.source}, Alias: c.name}
	}
	filter := q.base
	if like != nil {
		match := &query.LikeExpr{
			Expr:    &query.FunctionCall{Name: "LOWER", Args: []query.Expression{&query.Identifier{Name: q.likeCol}}},
			Pattern: &query.FunctionCall{Name: "LOWER", Args: []query.Expression{like}},
		}
		filter = andExpr(filter, match)
	}
	inner := &query.SelectStmt{
		Columns: cols,
		From:    &query.TableRef{Name: "information_schema." + q.table},
		Where:   filter,
	}
	if q.orderBy != "" {
		inner.OrderBy = []*query.OrderByExpr{{Expr: &query.Identifier{Name: q.orderBy}}}
	}
	stmt := inner
	if where != nil {
		stmt = &query.SelectStmt{
			Columns: []query.Expression{&query.StarExpr{}},
			From:    &query.TableRef{Subquery: inner, Name: "show_rows", Alias: "show_rows"},
			Where:   where,
		}
	}
	return db.query(ctx, "", stmt, nil)
}

func andExpr(a, b query.Expression) query.Expression {
	if a == nil {
		return b
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

// userTablesOnly limits information_schema.TABLES to the database's own
// tables and views.
var userTablesOnly = &query.BinaryExpr{
	Left:     &query.Identifier{Name: "TABLE_SCHEMA"},
	Operator: query.TokenNeq,
	Right:    &query.StringLiteral{Value: "information_schema"},
}

func (db *DB) executeShowTablesQuery(ctx context.Context, stmt *query.ShowTablesStmt) (*Rows, error) {
	q := showQuery{
		table:   "tables",
		columns: []showColumn{{"TABLE_NAME", "Tables_in_" + schemaName(ctx)}},
		base:    userTablesOnly,
		likeCol: "TABLE_NAME",
		orderBy: "TABLE_NAME",
	}
	if stmt.Full {
		q.columns = append(q.columns, showColumn{"TABLE_TYPE", "Table_type"})
	}
	return db.runShowQuery(ctx, q, stmt.Like, stmt.Where)
}

// executeShowColumnsInfo answers SHOW [FULL] COLUMNS and DESCRIBE. Plain
// SHOW COLUMNS and DESCRIBE used their own listing, which reported the
// internal type names (INTEGER, TEXT), a NULL default as the string
// "NULL", a string default with its quotes, and neither MUL nor the
// columns of a table-level PRIMARY KEY as keys.
func (db *DB) executeShowColumnsInfo(ctx context.Context, stmt *query.ShowColumnsStmt) (*Rows, error) {
	name := stmt.Table
	if table, err := db.catalog.GetTable(stmt.Table); err == nil {
		name = table.Name
	} else if _, isView := db.catalog.MySQLCreateView(stmt.Table); !isView {
		// Views have columns too (mysqldump reads them with SHOW FIELDS).
		return nil, err
	}
	q := showQuery{
		table:   "columns",
		columns: []showColumn{{"COLUMN_NAME", "Field"}, {"COLUMN_TYPE", "Type"}},
		base: &query.BinaryExpr{
			Left:     &query.Identifier{Name: "TABLE_NAME"},
			Operator: query.TokenEq,
			Right:    &query.StringLiteral{Value: name},
		},
		likeCol: "COLUMN_NAME",
		orderBy: "ORDINAL_POSITION",
	}
	if stmt.Full {
		q.columns = append(q.columns, showColumn{"COLLATION_NAME", "Collation"})
	}
	q.columns = append(q.columns, showColumn{"IS_NULLABLE", "Null"}, showColumn{"COLUMN_KEY", "Key"},
		showColumn{"COLUMN_DEFAULT", "Default"}, showColumn{"EXTRA", "Extra"})
	if stmt.Full {
		q.columns = append(q.columns, showColumn{"PRIVILEGES", "Privileges"}, showColumn{"COLUMN_COMMENT", "Comment"})
	}
	return db.runShowQuery(ctx, q, stmt.Like, stmt.Where)
}

func (db *DB) executeShowInfoQuery(ctx context.Context, stmt *query.ShowInfoStmt) (*Rows, error) {
	var q showQuery
	switch stmt.Kind {
	case "WARNINGS", "ERRORS":
		return &Rows{columns: []string{"Level", "Code", "Message"}}, nil
	case "PROCESSLIST":
		// Connections belong to the protocol servers; the engine lists none.
		return &Rows{columns: []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}}, nil
	case "VARIABLES":
		q = showQuery{table: "session_variables", likeCol: "VARIABLE_NAME", orderBy: "VARIABLE_NAME",
			columns: []showColumn{{"VARIABLE_NAME", "Variable_name"}, {"VARIABLE_VALUE", "Value"}}}
	case "STATUS":
		q = showQuery{table: "session_status", likeCol: "VARIABLE_NAME", orderBy: "VARIABLE_NAME",
			columns: []showColumn{{"VARIABLE_NAME", "Variable_name"}, {"VARIABLE_VALUE", "Value"}}}
	case "TABLE STATUS":
		q = showQuery{table: "tables", base: userTablesOnly, likeCol: "TABLE_NAME", orderBy: "TABLE_NAME",
			columns: []showColumn{{"TABLE_NAME", "Name"}, {"ENGINE", "Engine"}, {"VERSION", "Version"},
				{"ROW_FORMAT", "Row_format"}, {"TABLE_ROWS", "Rows"}, {"AVG_ROW_LENGTH", "Avg_row_length"},
				{"DATA_LENGTH", "Data_length"}, {"MAX_DATA_LENGTH", "Max_data_length"},
				{"INDEX_LENGTH", "Index_length"}, {"DATA_FREE", "Data_free"}, {"AUTO_INCREMENT", "Auto_increment"},
				{"CREATE_TIME", "Create_time"}, {"UPDATE_TIME", "Update_time"}, {"CHECK_TIME", "Check_time"},
				{"TABLE_COLLATION", "Collation"}, {"CHECKSUM", "Checksum"}, {"CREATE_OPTIONS", "Create_options"},
				{"TABLE_COMMENT", "Comment"}}}
	case "ENGINES":
		q = showQuery{table: "engines", likeCol: "ENGINE",
			columns: []showColumn{{"ENGINE", "Engine"}, {"SUPPORT", "Support"}, {"COMMENT", "Comment"},
				{"TRANSACTIONS", "Transactions"}, {"XA", "XA"}, {"SAVEPOINTS", "Savepoints"}}}
	case "COLLATION":
		q = showQuery{table: "collations", likeCol: "COLLATION_NAME", orderBy: "COLLATION_NAME",
			columns: []showColumn{{"COLLATION_NAME", "Collation"}, {"CHARACTER_SET_NAME", "Charset"}, {"ID", "Id"},
				{"IS_DEFAULT", "Default"}, {"IS_COMPILED", "Compiled"}, {"SORTLEN", "Sortlen"},
				{"PAD_ATTRIBUTE", "Pad_attribute"}}}
	case "CHARACTER SET":
		q = showQuery{table: "character_sets", likeCol: "CHARACTER_SET_NAME", orderBy: "CHARACTER_SET_NAME",
			columns: []showColumn{{"CHARACTER_SET_NAME", "Charset"}, {"DESCRIPTION", "Description"},
				{"DEFAULT_COLLATE_NAME", "Default collation"}, {"MAXLEN", "Maxlen"}}}
	case "TRIGGERS":
		q = showQuery{table: "triggers", likeCol: "EVENT_OBJECT_TABLE",
			columns: []showColumn{{"TRIGGER_NAME", "Trigger"}, {"EVENT_MANIPULATION", "Event"},
				{"EVENT_OBJECT_TABLE", "Table"}, {"ACTION_STATEMENT", "Statement"}, {"ACTION_TIMING", "Timing"},
				{"CREATED", "Created"}, {"SQL_MODE", "sql_mode"}, {"DEFINER", "Definer"},
				{"CHARACTER_SET_CLIENT", "character_set_client"}, {"COLLATION_CONNECTION", "collation_connection"},
				{"DATABASE_COLLATION", "Database Collation"}}}
	case "PROCEDURE STATUS", "FUNCTION STATUS":
		routineType := strings.TrimSuffix(stmt.Kind, " STATUS")
		q = showQuery{table: "routines", likeCol: "ROUTINE_NAME", orderBy: "ROUTINE_NAME",
			base: &query.BinaryExpr{Left: &query.Identifier{Name: "ROUTINE_TYPE"}, Operator: query.TokenEq,
				Right: &query.StringLiteral{Value: routineType}},
			columns: []showColumn{{"ROUTINE_SCHEMA", "Db"}, {"ROUTINE_NAME", "Name"}, {"ROUTINE_TYPE", "Type"},
				{"DEFINER", "Definer"}, {"LAST_ALTERED", "Modified"}, {"CREATED", "Created"},
				{"SECURITY_TYPE", "Security_type"}, {"ROUTINE_COMMENT", "Comment"},
				{"CHARACTER_SET_CLIENT", "character_set_client"}, {"COLLATION_CONNECTION", "collation_connection"},
				{"DATABASE_COLLATION", "Database Collation"}}}
	case "EVENTS":
		return &Rows{columns: []string{"Db", "Name", "Definer", "Time zone", "Type", "Execute at",
			"Interval value", "Interval field", "Starts", "Ends", "Status", "Originator",
			"character_set_client", "collation_connection", "Database Collation"}}, nil
	case "GRANTS":
		// Without accounts (the embedded engine) every session may do
		// everything; servers with authentication answer SHOW GRANTS
		// themselves.
		return &Rows{columns: []string{"Grants for root@%"},
			rows: [][]interface{}{{"GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"}}}, nil
	default:
		return nil, fmt.Errorf("unsupported SHOW %s", stmt.Kind)
	}
	rows, err := db.runShowQuery(ctx, q, stmt.Like, stmt.Where)
	if err != nil || stmt.Kind != "VARIABLES" {
		return rows, err
	}
	// Values the session overrides (its @@version, FOREIGN_KEY_CHECKS).
	if sess := sessionFrom(ctx); sess != nil {
		for _, row := range rows.rows {
			if name, ok := row[0].(string); ok {
				if v, ok := sess.variable("@@" + name); ok && v != nil {
					row[1] = fmt.Sprint(v)
				}
			}
		}
	}
	return rows, nil
}
