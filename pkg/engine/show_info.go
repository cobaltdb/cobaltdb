package engine

import (
	"context"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"strconv"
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
	// orderExprs replace orderBy with several keys (SHOW TRIGGERS).
	orderExprs []query.Expression
}

// runShowQuery runs q with the statement's LIKE pattern or WHERE condition
// (on the result column names).
func (db *DB) runShowQuery(ctx context.Context, q showQuery, like, where query.Expression, args []interface{}) (*Rows, error) {
	cols := make([]query.Expression, len(q.columns))
	for i, c := range q.columns {
		var src query.Expression = &query.Identifier{Name: c.source}
		if n, err := strconv.ParseInt(c.source, 10, 64); err == nil { // a constant column
			src = &query.NumberLiteral{Value: float64(n), Raw: c.source}
		}
		cols[i] = &query.AliasExpr{Expr: src, Alias: c.name}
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
	for _, e := range q.orderExprs {
		inner.OrderBy = append(inner.OrderBy, &query.OrderByExpr{Expr: e})
	}
	stmt := inner
	if where != nil {
		stmt = &query.SelectStmt{
			Columns: []query.Expression{&query.StarExpr{}},
			From:    &query.TableRef{Subquery: inner, Name: "show_rows", Alias: "show_rows"},
			Where:   where,
		}
	}
	// args: a prepared SHOW ... LIKE ? / WHERE ... = ? (Matomo's PDO
	// statements failed with "placeholder index out of range").
	rows, err := db.query(ctx, "", stmt, args)
	rows.dropWireOrigins()
	return rows, err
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

// likeHeader is the first column's name of SHOW TABLES and SHOW
// DATABASES: MySQL adds the LIKE pattern, "Tables_in_db (x%)".
func likeHeader(name string, like query.Expression) string {
	if lit, ok := like.(*query.StringLiteral); ok {
		return name + " (" + lit.Value + ")"
	}
	return name
}

func (db *DB) executeShowTablesQuery(ctx context.Context, stmt *query.ShowTablesStmt, args []interface{}) (*Rows, error) {
	q := showQuery{
		table:   "tables",
		columns: []showColumn{{"TABLE_NAME", likeHeader("Tables_in_"+schemaName(ctx), stmt.Like)}},
		base:    userTablesOnly,
		likeCol: "TABLE_NAME",
		orderBy: "TABLE_NAME",
	}
	if stmt.Full {
		q.columns = append(q.columns, showColumn{"TABLE_TYPE", "Table_type"})
	}
	return db.runShowQuery(ctx, q, stmt.Like, stmt.Where, args)
}

// executeShowColumnsInfo answers SHOW [FULL] COLUMNS and DESCRIBE. Plain
// SHOW COLUMNS and DESCRIBE used their own listing, which reported the
// internal type names (INTEGER, TEXT), a NULL default as the string
// "NULL", a string default with its quotes, and neither MUL nor the
// columns of a table-level PRIMARY KEY as keys.
func (db *DB) executeShowColumnsInfo(ctx context.Context, stmt *query.ShowColumnsStmt, args []interface{}) (*Rows, error) {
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
	rows, err := db.runShowQuery(ctx, q, stmt.Like, stmt.Where, args)
	if err == nil {
		overrideShowColumns(rows, showColumnOverrides["COLUMNS"])
	}
	if err == nil && stmt.Extended {
		if table, terr := db.catalog.GetTable(name); terr == nil {
			err = db.appendHiddenShowColumns(ctx, rows, table, stmt, args)
		}
	}
	return rows, err
}

// appendHiddenShowColumns adds InnoDB's hidden columns to SHOW EXTENDED
// COLUMNS: DB_ROW_ID for a table without a primary key, DB_TRX_ID and
// DB_ROLL_PTR, filtered by the statement's LIKE or WHERE.
func (db *DB) appendHiddenShowColumns(ctx context.Context, rows *Rows, table *catalog.TableDef, stmt *query.ShowColumnsStmt, args []interface{}) error {
	hidden := []string{"DB_TRX_ID", "DB_ROLL_PTR"}
	if len(table.PrimaryKey) == 0 {
		hidden = append([]string{"DB_ROW_ID"}, hidden...)
	}
	privileges := "select,insert,update,references"
	for i, c := range rows.columns {
		if c == "Privileges" && len(rows.rows) > 0 {
			if s, ok := rows.rows[0][i].(string); ok {
				privileges = s
			}
		}
	}
	for _, name := range hidden {
		row := make([]interface{}, len(rows.columns))
		vals := make(map[string]interface{}, len(rows.columns))
		for i, c := range rows.columns {
			switch c {
			case "Field":
				row[i] = name
			case "Type", "Key", "Extra", "Comment":
				row[i] = ""
			case "Null":
				row[i] = "NO"
			case "Privileges":
				row[i] = privileges
			}
			vals[c] = row[i]
		}
		var cond query.Expression
		switch {
		case stmt.Like != nil:
			cond = &query.LikeExpr{Expr: &query.StringLiteral{Value: name}, Pattern: stmt.Like}
		case stmt.Where != nil:
			cond = substituteParamsInExpr(stmt.Where, vals)
		}
		if cond != nil {
			_, res, err := db.catalog.Select(&query.SelectStmt{Columns: []query.Expression{cond}}, args)
			if err != nil {
				return err
			}
			if len(res) != 1 || len(res[0]) != 1 || !showConditionHolds(res[0][0]) {
				continue
			}
		}
		rows.rows = append(rows.rows, row)
	}
	return nil
}

func showConditionHolds(v interface{}) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case float64:
		return x != 0
	}
	return false
}

func (db *DB) executeShowInfoQuery(ctx context.Context, stmt *query.ShowInfoStmt, args []interface{}) (*Rows, error) {
	var q showQuery
	switch stmt.Kind {
	case "WARNINGS", "ERRORS", "COUNT WARNINGS", "COUNT ERRORS":
		return showDiagnostics(sessionFrom(ctx), stmt), nil
	case "PROCESSLIST":
		// Connections belong to the protocol servers; the engine lists none.
		return NewShowRows(ProcesslistColumns, nil, ProcesslistSpec(false)...), nil
	case "VARIABLES":
		table := "session_variables"
		if stmt.Global {
			table = "global_variables"
		}
		// MySQL lists variables in byte order of their names (innodb_flush_log_...
		// before innodb_flushing_...), not under information_schema's
		// case-insensitive collation.
		q = showQuery{table: table, likeCol: "VARIABLE_NAME",
			orderExprs: []query.Expression{&query.FunctionCall{Name: query.CollateFunction,
				Args: []query.Expression{&query.Identifier{Name: "VARIABLE_NAME"}, &query.StringLiteral{Value: "utf8mb4_bin"}}}},
			columns: []showColumn{{"VARIABLE_NAME", "Variable_name"}, {"VARIABLE_VALUE", "Value"}}}
	case "STATUS":
		// In MySQL's order (statusRows), not sorted by name.
		table := "session_status"
		if stmt.Global {
			table = "global_status"
		}
		q = showQuery{table: table, likeCol: "VARIABLE_NAME",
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
		// MySQL lists a table's triggers by event (INSERT, UPDATE,
		// DELETE), then timing and action order; they came in creation
		// order.
		field := func(col string, vals ...string) query.Expression {
			args := []query.Expression{&query.Identifier{Name: col}}
			for _, v := range vals {
				args = append(args, &query.StringLiteral{Value: v})
			}
			return &query.FunctionCall{Name: "FIELD", Args: args}
		}
		q = showQuery{table: "triggers", likeCol: "EVENT_OBJECT_TABLE",
			orderExprs: []query.Expression{&query.Identifier{Name: "EVENT_OBJECT_TABLE"},
				field("EVENT_MANIPULATION", "INSERT", "UPDATE", "DELETE"), field("ACTION_TIMING", "BEFORE", "AFTER"),
				&query.Identifier{Name: "ACTION_ORDER"}},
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
				{"ROUTINE_BODY", "Language"}, {"DEFINER", "Definer"}, {"LAST_ALTERED", "Modified"}, {"CREATED", "Created"},
				{"SECURITY_TYPE", "Security_type"}, {"ROUTINE_COMMENT", "Comment"},
				{"CHARACTER_SET_CLIENT", "character_set_client"}, {"COLLATION_CONNECTION", "collation_connection"},
				{"DATABASE_COLLATION", "Database Collation"}}}
	case "EVENTS":
		q = showQuery{table: "events", likeCol: "EVENT_NAME", orderBy: "EVENT_NAME",
			columns: []showColumn{{"EVENT_SCHEMA", "Db"}, {"EVENT_NAME", "Name"}, {"DEFINER", "Definer"},
				{"TIME_ZONE", "Time zone"}, {"EVENT_TYPE", "Type"}, {"EXECUTE_AT", "Execute at"},
				{"INTERVAL_VALUE", "Interval value"}, {"INTERVAL_FIELD", "Interval field"},
				{"STARTS", "Starts"}, {"ENDS", "Ends"}, {"STATUS", "Status"}, {"ORIGINATOR", "Originator"},
				{"CHARACTER_SET_CLIENT", "character_set_client"}, {"COLLATION_CONNECTION", "collation_connection"},
				{"DATABASE_COLLATION", "Database Collation"}}}
	case "OPEN TABLES":
		q = showQuery{table: "tables", likeCol: "TABLE_NAME", orderBy: "TABLE_NAME",
			base: &query.BinaryExpr{Left: &query.Identifier{Name: "TABLE_TYPE"}, Operator: query.TokenEq,
				Right: &query.StringLiteral{Value: "BASE TABLE"}},
			columns: []showColumn{{"TABLE_SCHEMA", "Database"}, {"TABLE_NAME", "Table"},
				{"0", "In_use"}, {"0", "Name_locked"}}}
	case "MASTER STATUS":
		// No binary log: MySQL without one returns an empty set.
		return &Rows{columns: []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}}, nil
	case "REPLICA STATUS", "SLAVE STATUS":
		return &Rows{columns: []string{"Replica_IO_State", "Source_Host", "Source_User", "Source_Port"}}, nil
	case "REPLICAS":
		// The replicas registered with this server: none (MySQL's columns).
		return &Rows{columns: []string{"Server_Id", "Host", "Port", "Source_Id", "Replica_UUID"}}, nil
	case "BINARY LOGS":
		return nil, ErrNoBinaryLogging
	case "BINLOG EVENTS":
		// No binary log: no events (MySQL's columns).
		return &Rows{columns: []string{"Log_name", "Pos", "Event_type", "Server_id", "End_log_pos", "Info"}}, nil
	case "PROFILES":
		// Profiling is not kept (it is deprecated in MySQL): no profiles.
		return &Rows{columns: []string{"Query_ID", "Duration", "Query"}}, nil
	case "PROFILE":
		return &Rows{columns: []string{"Status", "Duration"}}, nil
	case "ENGINE STATUS":
		// No InnoDB monitor; monitoring tools get MySQL's row shape.
		return &Rows{columns: []string{"Type", "Name", "Status"},
			rows: [][]interface{}{{"InnoDB", "", "\n=====================================\nCobaltDB: no InnoDB monitor output\n=====================================\n"}}}, nil
	case "ENGINE MUTEX":
		return &Rows{columns: []string{"Type", "Name", "Status"}}, nil
	case "PRIVILEGES":
		rows := make([][]interface{}, 0, len(mysqlPrivileges))
		for _, p := range mysqlPrivileges {
			rows = append(rows, []interface{}{p[0], p[1], p[2]})
		}
		return &Rows{columns: []string{"Privilege", "Context", "Comment"}, rows: rows}, nil
	case "PLUGINS":
		rows := make([][]interface{}, 0, len(catalog.ServerPlugins))
		for _, pl := range catalog.ServerPlugins {
			rows = append(rows, []interface{}{pl.Name, "ACTIVE", pl.Type, nil, "GPL"})
		}
		return withShowMetadata(&Rows{columns: []string{"Name", "Status", "Type", "Library", "License"}, rows: rows},
			"VARCHAR(64)!", "VARCHAR(10)!", "VARCHAR(80)!", "VARCHAR(64)", "VARCHAR(80)"), nil
	case "GRANTS":
		// Without accounts (the embedded engine) every session may do
		// everything; servers with authentication answer SHOW GRANTS
		// themselves.
		return withShowMetadata(&Rows{columns: []string{"Grants for root@%"},
			rows: [][]interface{}{{"GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"}}}, "VARCHAR(1024)!"), nil
	default:
		return nil, fmt.Errorf("unsupported SHOW %s", stmt.Kind)
	}
	rows, err := db.runShowQuery(ctx, q, stmt.Like, stmt.Where, args)
	if err == nil {
		overrideShowColumns(rows, showColumnOverrides[stmt.Kind])
	}
	if err != nil || stmt.Kind != "VARIABLES" || stmt.Global {
		return rows, err
	}
	// Values the session overrides (its @@version, FOREIGN_KEY_CHECKS).
	if sess := sessionFrom(ctx); sess != nil {
		for _, row := range rows.rows {
			if name, ok := row[0].(string); ok {
				if v, ok := sess.variable("@@" + name); ok && v != nil {
					row[1] = catalog.ShowVariableValue(name, fmt.Sprint(v))
				}
			}
		}
	}
	return rows, nil
}

// ErrNoBinaryLogging answers SHOW BINARY LOGS (MySQL error 1381): the
// engine keeps no binary log.
var ErrNoBinaryLogging = errors.New("You are not using binary logging") //nolint:staticcheck // MySQL's message (1381)

// mysqlPrivileges is SHOW PRIVILEGES: privilege, context, comment, MySQL
// 8.4's list in its order (static and dynamic privileges).
var mysqlPrivileges = [][3]string{
	{"Alter", "Tables", "To alter the table"},
	{"Alter routine", "Functions,Procedures", "To alter or drop stored functions/procedures"},
	{"Create", "Databases,Tables,Indexes", "To create new databases and tables"},
	{"Create routine", "Databases", "To use CREATE FUNCTION/PROCEDURE"},
	{"Create role", "Server Admin", "To create new roles"},
	{"Create temporary tables", "Databases", "To use CREATE TEMPORARY TABLE"},
	{"Create view", "Tables", "To create new views"},
	{"Create user", "Server Admin", "To create new users"},
	{"Delete", "Tables", "To delete existing rows"},
	{"Drop", "Databases,Tables", "To drop databases, tables, and views"},
	{"Drop role", "Server Admin", "To drop roles"},
	{"Event", "Server Admin", "To create, alter, drop and execute events"},
	{"Execute", "Functions,Procedures", "To execute stored routines"},
	{"File", "File access on server", "To read and write files on the server"},
	{"Grant option", "Databases,Tables,Functions,Procedures", "To give to other users those privileges you possess"},
	{"Index", "Tables", "To create or drop indexes"},
	{"Insert", "Tables", "To insert data into tables"},
	{"Lock tables", "Databases", "To use LOCK TABLES (together with SELECT privilege)"},
	{"Process", "Server Admin", "To view the plain text of currently executing queries"},
	{"Proxy", "Server Admin", "To make proxy user possible"},
	{"References", "Databases,Tables", "To have references on tables"},
	{"Reload", "Server Admin", "To reload or refresh tables, logs and privileges"},
	{"Replication client", "Server Admin", "To ask where the slave or master servers are"},
	{"Replication slave", "Server Admin", "To read binary log events from the master"},
	{"Select", "Tables", "To retrieve rows from table"},
	{"Show databases", "Server Admin", "To see all databases with SHOW DATABASES"},
	{"Show view", "Tables", "To see views with SHOW CREATE VIEW"},
	{"Shutdown", "Server Admin", "To shut down the server"},
	{"Super", "Server Admin", "To use KILL thread, SET GLOBAL, CHANGE REPLICATION SOURCE, etc."},
	{"Trigger", "Tables", "To use triggers"},
	{"Create tablespace", "Server Admin", "To create/alter/drop tablespaces"},
	{"Update", "Tables", "To update existing rows"},
	{"Usage", "Server Admin", "No privileges - allow connect only"},
	{"AUDIT_ABORT_EXEMPT", "Server Admin", ""},
	{"FIREWALL_EXEMPT", "Server Admin", ""},
	{"OPTIMIZE_LOCAL_TABLE", "Server Admin", ""},
	{"ALLOW_NONEXISTENT_DEFINER", "Server Admin", ""},
	{"SET_ANY_DEFINER", "Server Admin", ""},
	{"SENSITIVE_VARIABLES_OBSERVER", "Server Admin", ""},
	{"AUTHENTICATION_POLICY_ADMIN", "Server Admin", ""},
	{"GROUP_REPLICATION_STREAM", "Server Admin", ""},
	{"FLUSH_PRIVILEGES", "Server Admin", ""},
	{"XA_RECOVER_ADMIN", "Server Admin", ""},
	{"CONNECTION_ADMIN", "Server Admin", ""},
	{"CLONE_ADMIN", "Server Admin", ""},
	{"ENCRYPTION_KEY_ADMIN", "Server Admin", ""},
	{"INNODB_REDO_LOG_ARCHIVE", "Server Admin", ""},
	{"SESSION_VARIABLES_ADMIN", "Server Admin", ""},
	{"APPLICATION_PASSWORD_ADMIN", "Server Admin", ""},
	{"REPLICATION_SLAVE_ADMIN", "Server Admin", ""},
	{"BACKUP_ADMIN", "Server Admin", ""},
	{"GROUP_REPLICATION_ADMIN", "Server Admin", ""},
	{"SYSTEM_VARIABLES_ADMIN", "Server Admin", ""},
	{"BINLOG_ADMIN", "Server Admin", ""},
	{"PERSIST_RO_VARIABLES_ADMIN", "Server Admin", ""},
	{"TRANSACTION_GTID_TAG", "Server Admin", ""},
	{"PASSWORDLESS_USER_ADMIN", "Server Admin", ""},
	{"ROLE_ADMIN", "Server Admin", ""},
	{"INNODB_REDO_LOG_ENABLE", "Server Admin", ""},
	{"RESOURCE_GROUP_USER", "Server Admin", ""},
	{"BINLOG_ENCRYPTION_ADMIN", "Server Admin", ""},
	{"SERVICE_CONNECTION_ADMIN", "Server Admin", ""},
	{"SHOW_ROUTINE", "Server Admin", ""},
	{"RESOURCE_GROUP_ADMIN", "Server Admin", ""},
	{"SYSTEM_USER", "Server Admin", ""},
	{"TABLE_ENCRYPTION_ADMIN", "Server Admin", ""},
	{"TELEMETRY_LOG_ADMIN", "Server Admin", ""},
	{"FLUSH_STATUS", "Server Admin", ""},
	{"REPLICATION_APPLIER", "Server Admin", ""},
	{"FLUSH_OPTIMIZER_COSTS", "Server Admin", ""},
	{"AUDIT_ADMIN", "Server Admin", ""},
	{"FLUSH_USER_RESOURCES", "Server Admin", ""},
	{"FLUSH_TABLES", "Server Admin", ""},
}
