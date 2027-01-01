package catalog

import (
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// information_schema: the tables MySQL clients, ORMs and migration tools
// read to inspect a schema (TABLES, COLUMNS, STATISTICS, constraints,
// variables, ...). They are built from the catalog when a query names one
// and registered as per-query results (setLocalCTEResult), so filters,
// joins and ordering work as on any table. The parser keeps the name as
// "information_schema.<table>" (lowercase).

const informationSchemaPrefix = "information_schema."

// informationSchemaCatalog is TABLE_CATALOG / CONSTRAINT_CATALOG, as in MySQL.
const informationSchemaCatalog = "def"

// schemaNameStore maps goroutine ID -> the schemaView of the statement's
// session; the zero value is ready.
type schemaNameStore struct {
	m sync.Map
}

// schemaView is what information_schema shows a session: the database name
// it reports (USE, the MySQL handshake database) and which tables and views
// it lists.
type schemaView struct {
	name    string
	visible func(table string) bool // nil: every table
	// processes lists the server connections the session may see, as
	// information_schema.PROCESSLIST rows (ID, USER, HOST, DB, COMMAND,
	// TIME, STATE, INFO); nil: none (embedded use).
	processes           func() [][]interface{}
	connectAttrs        func() [][]interface{}
	accountConnectAttrs func() [][]interface{}
}

// BindSchemaView makes name the database name information_schema reports,
// and visible the filter on the tables and views it lists, for statements
// run on the calling goroutine until the returned function is called. An
// empty name keeps DefaultSchemaName; a nil visible lists every table.
// Servers pass the connected user's privileges, as MySQL lists only the
// tables a user holds some privilege on.
func (c *Catalog) BindSchemaView(name string, visible func(table string) bool, processes ...func() [][]interface{}) func() {
	var procs, connAttrs, acctConnAttrs func() [][]interface{}
	if len(processes) > 0 {
		procs = processes[0]
	}
	if len(processes) > 1 {
		connAttrs = processes[1]
	}
	if len(processes) > 2 {
		acctConnAttrs = processes[2]
	}
	if name == "" && visible == nil && procs == nil && connAttrs == nil && acctConnAttrs == nil {
		return func() {}
	}
	if name == "" {
		name = DefaultSchemaName
	}
	gid := goroutineID()
	prev, had := c.schemaName.m.Load(gid)
	c.schemaName.m.Store(gid, schemaView{
		name:                name,
		visible:             visible,
		processes:           procs,
		connectAttrs:        connAttrs,
		accountConnectAttrs: acctConnAttrs,
	})
	return func() {
		if had {
			c.schemaName.m.Store(gid, prev)
			return
		}
		c.schemaName.m.Delete(gid)
	}
}

func (c *Catalog) currentSchemaView() schemaView {
	if v, ok := c.schemaName.m.Load(goroutineID()); ok {
		return v.(schemaView)
	}
	return schemaView{name: DefaultSchemaName}
}

func (c *Catalog) currentSchemaName() string {
	return c.currentSchemaView().name
}

// isInformationSchemaName reports whether a FROM/JOIN name is an
// information_schema table.
func isInformationSchemaName(name string) bool {
	return len(name) > len(informationSchemaPrefix) &&
		strings.EqualFold(name[:len(informationSchemaPrefix)], informationSchemaPrefix)
}

// registerInformationSchemaTables builds the information_schema tables stmt
// reads in its FROM and JOIN clauses and registers them for the query; the
// returned function unregisters them. Callers hold c.mu.
func (c *Catalog) registerInformationSchemaTables(stmt *query.SelectStmt) (func(), error) {
	if stmt == nil || stmt.From == nil {
		return func() {}, nil
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}
	schema := c.currentSchemaName()
	if named := c.informationSchemaNamedSchema(stmt); named != "" {
		schema = named
	}
	for _, ref := range refs {
		if ref != nil && strings.HasPrefix(ref.Name, "mysql.") && query.MySQLSystemTables[ref.Name[len("mysql."):]] {
			cleanups = append(cleanups, c.setLocalCTEResult(ref.Name, c.mysqlSystemTableResult(ref.Name)))
			continue
		}
		if ref == nil || !isInformationSchemaName(ref.Name) {
			continue
		}
		rs, err := c.informationSchemaResult(toLowerFast(ref.Name[len(informationSchemaPrefix):]), schema, informationSchemaTableFilter(stmt, ref, len(refs)))
		if err != nil {
			cleanup()
			return nil, err
		}
		// MySQL's information_schema names of columns, indexes and
		// constraints are case-insensitive (`ORDER BY CONSTRAINT_NAME`
		// sorts PRIMARY between other names), its schema and table names
		// and most texts binary (informationSchemaColumnCollation).
		if rs.collations == nil {
			rs.collations = make([]string, len(rs.columns))
			table := ref.Name[len(informationSchemaPrefix):]
			for i := range rs.collations {
				rs.collations[i] = informationSchemaColumnCollation(table, rs.columns[i])
			}
		}
		// The collation checks run only once a folding collation is in
		// use; without a case-insensitive table they were off, and
		// information_schema sorted PRIMARY before lower-case names.
		c.foldingCollations.Store(true)
		cleanups = append(cleanups, c.setLocalCTEResult(ref.Name, rs))
	}
	return cleanup, nil
}

// SessionStatusReader is implemented by a bound user variable store (the
// engine's session) that counts some status variables itself
// (SESSION_STATUS: Questions, the Com_* counters).
type SessionStatusReader interface {
	SessionStatus(name string) (int64, bool)
}

func sessionStatusValue(session SessionStatusReader, table, name string) (int64, bool) {
	if session == nil || table != "session_status" {
		return 0, false
	}
	return session.SessionStatus(name)
}

// SetStatusProvider sets the source of information_schema.GLOBAL_STATUS
// and SESSION_STATUS (fn(true) for GLOBAL_STATUS)
// and SESSION_STATUS (SHOW STATUS): name/value pairs, sorted by name.
func (c *Catalog) SetStatusProvider(fn func(global bool) [][2]string) {
	c.statusProvider.Store(fn)
}

// digestTableNames are the performance_schema tables SetDigestTables
// serves.
var digestTableNames = map[string]bool{
	"events_statements_summary_by_digest":   true,
	"events_statements_histogram_by_digest": true,
	"events_statements_histogram_global":    true,
}

// SetDigestTables sets the source of performance_schema's statement
// digest tables (events_statements_summary_by_digest and the two
// statement histograms): fn returns a table's rows in its columns' order.
func (c *Catalog) SetDigestTables(fn func(table string) [][]interface{}) {
	c.digestTables.Store(fn)
}

// ServerPlugin is a plugin information_schema.PLUGINS and SHOW PLUGINS list.
type ServerPlugin struct {
	Name, Type, TypeVersion, Description string
}

// ServerPlugins are the "plugins" CobaltDB has: the MySQL authentication
// methods it speaks and its storage engine (phpMyAdmin's plugin page reads
// information_schema.PLUGINS).
var ServerPlugins = []ServerPlugin{
	{"mysql_native_password", "AUTHENTICATION", "2.1", "Native MySQL authentication"},
	{"caching_sha2_password", "AUTHENTICATION", "2.1", "Caching sha2 authentication"},
	{"InnoDB", "STORAGE ENGINE", "80400.0", "CobaltDB storage engine"},
}

// informationSchemaTableNames lists the information_schema tables served.
// The status, variable and thread tables are performance_schema's in MySQL
// 8.4 (served under information_schema for it), so TABLES does not list
// them here.
var informationSchemaTableNames = []string{
	"character_sets", "check_constraints", "collation_character_set_applicability", "collations",
	"column_statistics", "columns", "engines", "events", "files",
	"innodb_indexes", "innodb_tables", "innodb_trx", "key_column_usage", "keywords",
	"parameters", "partitions", "plugins", "processlist", "referential_constraints", "routines",
	"schemata", "st_geometry_columns", "st_units_of_measure", "statistics",
	"table_constraints", "tables", "triggers", "view_table_usage", "views",
	"user_privileges", "schema_privileges", "table_privileges", "column_privileges",
}

func (c *Catalog) informationSchemaResult(table, schema string, only map[string]bool) (*cteResultSet, error) {
	// The tables to list: all, or for a query that names its TABLE_NAME
	// (only, informationSchemaTableFilter) just those. Building every
	// table's rows for each `WHERE table_name = 'x'` made a schema check
	// per table cost O(tables), and Moodle's install O(tables^2).
	sorted := c.sortedTables()
	if only != nil && informationSchemaFilterable[table] {
		kept := sorted[:0:0]
		for _, t := range sorted {
			if only[strings.ToLower(t.Name)] {
				kept = append(kept, t)
			}
		}
		sorted = kept
	}
	// Each table's keys, built once (columnKey read them per column).
	keysCache := map[*TableDef][]tableKey{}
	keysOf := func(t *TableDef) []tableKey {
		k, ok := keysCache[t]
		if !ok {
			k = c.tableKeys(t)
			keysCache[t] = k
		}
		return k
	}
	rs := &cteResultSet{}
	add := func(row ...interface{}) { rs.rows = append(rs.rows, row) }
	if fn, _ := c.digestTables.Load().(func(string) [][]interface{}); fn != nil && digestTableNames[table] {
		// performance_schema's statement digest tables (the engine's
		// statement_digests.go).
		return &cteResultSet{columns: query.PerformanceSchemaTables[table], rows: fn(table)}, nil
	}
	switch table {
	case "schemata":
		rs.columns = []string{"CATALOG_NAME", "SCHEMA_NAME", "DEFAULT_CHARACTER_SET_NAME", "DEFAULT_COLLATION_NAME", "SQL_PATH", "DEFAULT_ENCRYPTION"}
		for _, name := range c.databaseNamesLocked(schema) {
			if name == "information_schema" {
				add(informationSchemaCatalog, name, "utf8mb3", "utf8mb3_general_ci", nil, "NO")
			} else {
				add(informationSchemaCatalog, name, collationCharset(c.DatabaseCollation()), c.DatabaseCollation(), nil, "NO")
			}
		}
	case "tables":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE", "ENGINE", "VERSION",
			"ROW_FORMAT", "TABLE_ROWS", "AVG_ROW_LENGTH", "DATA_LENGTH", "MAX_DATA_LENGTH", "INDEX_LENGTH",
			"DATA_FREE", "AUTO_INCREMENT", "CREATE_TIME", "UPDATE_TIME", "CHECK_TIME", "TABLE_COLLATION",
			"CHECKSUM", "CREATE_OPTIONS", "TABLE_COMMENT"}
		for _, t := range sorted {
			if t.Temporary {
				continue // MySQL lists no temporary table in TABLES (SHOW TABLES)
			}
			var autoInc interface{}
			for _, col := range t.Columns {
				if col.AutoIncrement {
					autoInc = atomic.LoadInt64(&t.AutoIncSeq) + 1
					break
				}
			}
			created := dictionaryTime(0)
			if t.CreatedAt > 0 {
				created = time.Unix(0, t.CreatedAt).UTC().Format("2006-01-02 15:04:05")
			}
			rows := c.estimatedTableRows(t)
			dataLen, indexLen := c.tableStorageBytes(t)
			avgRow := int64(0)
			if rows > 0 {
				avgRow = dataLen / rows
			}
			rowFormat, createOptions := "Dynamic", tableCreateOptions(t)
			if t.RowFormat != "" && t.RowFormat != "DEFAULT" {
				rowFormat = strings.ToUpper(t.RowFormat[:1]) + strings.ToLower(t.RowFormat[1:])
			}
			add(informationSchemaCatalog, schema, t.Name, "BASE TABLE", "InnoDB", int64(10), rowFormat,
				rows, avgRow, dataLen, int64(0), indexLen, int64(0), autoInc, created, nil, nil, tableCollation(t), nil, createOptions, t.Comment)
		}
		for _, name := range c.sortedViewNames() {
			add(informationSchemaCatalog, schema, name, "VIEW", nil, nil, nil, nil, nil, nil, nil, nil, nil,
				nil, dictionaryTime(c.viewCreated[name]), nil, nil, nil, nil, nil, "VIEW")
		}
		for _, name := range append(append([]string(nil), informationSchemaTableNames...), informationSchemaMoreTables...) {
			add(informationSchemaCatalog, "information_schema", strings.ToUpper(name), "SYSTEM VIEW", nil, int64(10),
				nil, nil, nil, nil, nil, nil, nil, nil, dictionaryTime(0), nil, nil, "utf8mb3_general_ci", nil, "", "")
		}
	case "columns":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION",
			"COLUMN_DEFAULT", "IS_NULLABLE", "DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH",
			"NUMERIC_PRECISION", "NUMERIC_SCALE", "DATETIME_PRECISION", "CHARACTER_SET_NAME", "COLLATION_NAME",
			"COLUMN_TYPE", "COLUMN_KEY", "EXTRA", "PRIVILEGES", "COLUMN_COMMENT", "GENERATION_EXPRESSION", "SRS_ID"}
		for _, t := range sorted {
			position := int64(0)
			for _, col := range t.Columns {
				if col.Hidden {
					continue // a functional index part
				}
				position++
				ci := columnInfo(t, &col)
				add(informationSchemaCatalog, schema, t.Name, col.Name, position, ci.def, ci.nullable, ci.dataType,
					ci.charLen, octetLengthForCharset(ci.dataType, ci.charLen, ci.charset), ci.precision, ci.scale, ci.datetimePrecision, ci.charset, ci.collation, ci.columnType,
					columnKeyFrom(t, col, keysOf(t)), ci.extra, "select,insert,update,references", col.Comment, mysqlGenerationExpression(col.Generated), columnSRSID(&col))
			}
		}
		for _, name := range c.sortedViewNames() {
			names, ok := derivedSelectColumnNames(c.views[name])
			bound, typed := boundViewColumnTypes(name)
			if !ok {
				// SELECT * or unaliased expressions: the engine's names.
				if !typed || len(bound.Names) == 0 {
					continue
				}
				names = bound.Names
			}
			if typed && len(bound.Types) != len(names) {
				typed = false
			}
			origins := c.viewColumnOrigins(c.views[name])
			viewDef := &TableDef{Name: name, Collation: c.defaultCollation}
			for i, colName := range names {
				if i < len(origins) && origins[i].col != nil {
					// A column read from a table column: that column's
					// type, nullability, default and comment, as MySQL
					// reports view columns (Connector/J's getColumns).
					o := origins[i]
					ci := columnInfo(o.table, o.col)
					if o.nullable {
						ci.nullable = "YES"
					}
					def := ci.def
					if o.col.AutoIncrement {
						def = "0" // MySQL's view column default for AUTO_INCREMENT
					}
					add(informationSchemaCatalog, schema, name, colName, int64(i+1), def, ci.nullable, ci.dataType,
						ci.charLen, octetLengthForCharset(ci.dataType, ci.charLen, ci.charset), ci.precision, ci.scale, ci.datetimePrecision, ci.charset, ci.collation, ci.columnType,
						"", "", "select,insert,update,references", o.col.Comment, "", nil)
					continue
				}
				if typed {
					var item query.Expression
					if i < len(c.views[name].Columns) {
						item = c.views[name].Columns[i]
					}
					if ci, def, ok := viewExprColumn(viewDef, item, colName, bound.Types[i], i < len(bound.NotNull) && bound.NotNull[i]); ok {
						add(informationSchemaCatalog, schema, name, colName, int64(i+1), def, ci.nullable, ci.dataType,
							ci.charLen, octetLengthForCharset(ci.dataType, ci.charLen, ci.charset), ci.precision, ci.scale, ci.datetimePrecision, ci.charset, ci.collation, ci.columnType,
							"", "", "select,insert,update,references", "", "", nil)
						continue
					}
				}
				add(informationSchemaCatalog, schema, name, colName, int64(i+1), nil, "YES", "text",
					int64(65535), int64(65535), nil, nil, nil, "utf8mb4", DefaultCollation, "text",
					"", "", "select,insert,update,references", "", "", nil)
			}
		}
	case "statistics":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "NON_UNIQUE", "INDEX_SCHEMA",
			"INDEX_NAME", "SEQ_IN_INDEX", "COLUMN_NAME", "COLLATION", "CARDINALITY", "SUB_PART", "PACKED",
			"NULLABLE", "INDEX_TYPE", "COMMENT", "INDEX_COMMENT", "IS_VISIBLE", "EXPRESSION"}
		for _, t := range sorted {
			// CARDINALITY: the table's row estimate (exact for unique keys;
			// an upper bound for others), as MySQL fills it from statistics.
			cardinality := c.estimatedTableRows(t)
			for _, idx := range keysOf(t) {
				nonUnique := int64(1)
				if idx.unique {
					nonUnique = 0
				}
				for i, colName := range idx.columns {
					nullable := "YES"
					if col := columnByName(t, colName); col != nil && (col.NotNull || col.PrimaryKey) || containsFold(t.PrimaryKey, colName) {
						nullable = ""
					}
					subPart, order := keyPartOption(idx.options, i)
					var collation interface{} = order
					indexType := "BTREE"
					if idx.fullText {
						collation, indexType = nil, "FULLTEXT"
					} else if idx.spatial {
						subPart, indexType = int64(32), "SPATIAL" // MySQL's
					}
					var column, expression interface{} = colName, nil
					if col := columnByName(t, colName); col != nil && col.Hidden {
						// a functional key part
						column, expression, nullable = FunctionalKeyPart(t, *col)
						if s, ok := expression.(string); ok {
							expression = MySQLEscapedExpression(s)
						}
					}
					visible := "YES"
					if idx.invisible {
						visible = "NO"
					}
					add(informationSchemaCatalog, schema, t.Name, nonUnique, schema, idx.name, int64(i+1), column,
						collation, cardinality, subPart, nil, nullable, indexType, "", idx.comment, visible, expression)
				}
			}
		}
	case "table_constraints":
		rs.columns = []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_SCHEMA",
			"TABLE_NAME", "CONSTRAINT_TYPE", "ENFORCED"}
		for _, t := range sorted {
			for _, idx := range keysOf(t) {
				switch {
				case idx.name == "PRIMARY":
					add(informationSchemaCatalog, schema, idx.name, schema, t.Name, "PRIMARY KEY", "YES")
				case idx.unique:
					add(informationSchemaCatalog, schema, idx.name, schema, t.Name, "UNIQUE", "YES")
				}
			}
			for i, fk := range t.ForeignKeys {
				add(informationSchemaCatalog, schema, foreignKeyName(t, fk, i), schema, t.Name, "FOREIGN KEY", "YES")
			}
			for _, chk := range checksByName(t) {
				add(informationSchemaCatalog, schema, chk.name, schema, t.Name, "CHECK", chk.enforcedText())
			}
		}
	case "user_privileges", "schema_privileges", "table_privileges", "column_privileges":
		p := c.privilegeTableResult(table, schema)
		rs.columns, rs.rows = p.columns, p.rows
	case "st_geometry_columns":
		// The spatial columns, with their SRID attribute (MySQL's view).
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "SRS_NAME", "SRS_ID", "GEOMETRY_TYPE_NAME"}
		for _, t := range sorted {
			for i := range t.Columns {
				col := &t.Columns[i]
				if _, spatial := spatialColumnKind(col.SQLType); !spatial || col.Hidden {
					continue
				}
				var srsName interface{}
				if col.SRID != nil {
					srsName = spatialReferenceSystems[*col.SRID].name
				}
				add(informationSchemaCatalog, schema, t.Name, col.Name, srsName, columnSRSID(col), strings.ToLower(mysqlColumnTypeText(*col)))
			}
		}
	case "check_constraints":
		rs.columns = []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "CHECK_CLAUSE"}
		for _, t := range sorted {
			for _, chk := range checksByName(t) {
				add(informationSchemaCatalog, schema, chk.name, MySQLEscapedExpression(mysqlGeneratedText(chk.clause)))
			}
		}
	case "key_column_usage":
		rs.columns = []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_CATALOG",
			"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION", "POSITION_IN_UNIQUE_CONSTRAINT",
			"REFERENCED_TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "REFERENCED_COLUMN_NAME"}
		for _, t := range sorted {
			for _, idx := range keysOf(t) {
				if !idx.unique {
					continue
				}
				for i, col := range idx.columns {
					add(informationSchemaCatalog, schema, idx.name, informationSchemaCatalog, schema, t.Name, col,
						int64(i+1), nil, nil, nil, nil)
				}
			}
			for n, fk := range t.ForeignKeys {
				for i, col := range fk.Columns {
					var refCol interface{}
					if i < len(fk.ReferencedColumns) {
						refCol = fk.ReferencedColumns[i]
					}
					add(informationSchemaCatalog, schema, foreignKeyName(t, fk, n), informationSchemaCatalog, schema,
						t.Name, col, int64(i+1), int64(i+1), schema, fk.ReferencedTable, refCol)
				}
			}
		}
	case "referential_constraints":
		rs.columns = []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME",
			"UNIQUE_CONSTRAINT_CATALOG", "UNIQUE_CONSTRAINT_SCHEMA", "UNIQUE_CONSTRAINT_NAME", "MATCH_OPTION",
			"UPDATE_RULE", "DELETE_RULE", "TABLE_NAME", "REFERENCED_TABLE_NAME"}
		for _, t := range sorted {
			for n, fk := range t.ForeignKeys {
				uniqueName := "PRIMARY"
				if parent, err := c.getTableLocked(fk.ReferencedTable); err == nil {
					if name := referencedKeyName(keysOf(parent), referencedColumnsForTable(parent, fk)); name != "" {
						uniqueName = name
					}
				}
				add(informationSchemaCatalog, schema, foreignKeyName(t, fk, n), informationSchemaCatalog, schema,
					uniqueName, "NONE", referentialRule(fk.OnUpdate), referentialRule(fk.OnDelete), t.Name, fk.ReferencedTable)
			}
		}
	case "views":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "VIEW_DEFINITION", "CHECK_OPTION",
			"IS_UPDATABLE", "DEFINER", "SECURITY_TYPE", "CHARACTER_SET_CLIENT", "COLLATION_CONNECTION"}
		for _, name := range c.sortedViewNames() {
			client, connection := c.creationCharsetLocked("view:" + name)
			updatable := "NO"
			if c.viewUpdatableLocked(name, 0) {
				updatable = "YES"
			}
			add(informationSchemaCatalog, schema, name, c.viewDefinitionLocked(name, schema), viewCheckOptionKind(c.viewSQL[name]), updatable,
				"root@localhost", viewSecurity(c.viewSQL[name]), client, connection)
		}
	case "view_table_usage":
		// The tables and views each view's query names (subqueries too;
		// not its CTEs or derived tables), as MySQL lists them.
		rs.columns = []string{"VIEW_CATALOG", "VIEW_SCHEMA", "VIEW_NAME", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME"}
		for _, name := range c.sortedViewNames() {
			view := c.views[name]
			if view == nil {
				continue
			}
			seen := map[string]bool{}
			var used []string
			for _, ref := range query.TablesReadBy(view) {
				actual := ""
				if t, ok := c.tables[ref]; ok {
					actual = t.Name
				} else if _, ok := c.views[ref]; ok {
					actual = ref
				} else {
					for tn, t := range c.tables {
						if strings.EqualFold(tn, ref) {
							actual = t.Name
							break
						}
					}
					if actual == "" {
						for vn := range c.views {
							if strings.EqualFold(vn, ref) {
								actual = vn
								break
							}
						}
					}
				}
				if actual == "" || seen[strings.ToLower(actual)] {
					continue
				}
				seen[strings.ToLower(actual)] = true
				used = append(used, actual)
			}
			sort.Strings(used)
			for _, u := range used {
				add(informationSchemaCatalog, schema, name, informationSchemaCatalog, schema, u)
			}
		}
	case "session_variables", "global_variables":
		rs.columns = []string{"VARIABLE_NAME", "VARIABLE_VALUE"}
		session, _ := boundUserVariables().(SessionVariableReader)
		for _, name := range knownSystemVariables {
			var v interface{}
			if table == "global_variables" {
				v = c.systemVariable("global." + name)
			} else if sv, ok := sessionValue(session, name); ok {
				v = sv
			} else {
				v = c.systemVariable(name)
			}
			value := ""
			if v != nil {
				value = fmt.Sprint(v)
			}
			add(name, ShowVariableValue(name, value))
		}
	case "plugins":
		rs.columns = []string{"PLUGIN_NAME", "PLUGIN_VERSION", "PLUGIN_STATUS", "PLUGIN_TYPE", "PLUGIN_TYPE_VERSION",
			"PLUGIN_LIBRARY", "PLUGIN_LIBRARY_VERSION", "PLUGIN_AUTHOR", "PLUGIN_DESCRIPTION", "PLUGIN_LICENSE", "LOAD_OPTION"}
		for _, pl := range ServerPlugins {
			add(pl.Name, "1.0", "ACTIVE", pl.Type, pl.TypeVersion, nil, nil, "CobaltDB", pl.Description, "GPL", "FORCE")
		}
	case "engines":
		rs.columns = []string{"ENGINE", "SUPPORT", "COMMENT", "TRANSACTIONS", "XA", "SAVEPOINTS"}
		add("InnoDB", "DEFAULT", "CobaltDB storage engine: transactions, row-level checks and foreign keys", "YES", "YES", "YES") // XA transactions too
	case "collations":
		rs.columns = []string{"COLLATION_NAME", "CHARACTER_SET_NAME", "ID", "IS_DEFAULT", "IS_COMPILED", "SORTLEN", "PAD_ATTRIBUTE"}
		utf8mb4Default := c.utf8mb4DefaultCollation()
		for _, coll := range c.reportedCollations() {
			isDefault := ""
			if coll.isDefault && coll.charset != "utf8mb4" || coll.name == utf8mb4Default {
				isDefault = "Yes"
			}
			pad := "PAD SPACE"
			if coll.noPad {
				pad = "NO PAD"
			}
			var id interface{}
			if coll.id > 0 {
				id = coll.id
			}
			add(coll.name, coll.charset, id, isDefault, "Yes", coll.sortLen, pad)
		}
	case "collation_character_set_applicability":
		rs.columns = []string{"COLLATION_NAME", "CHARACTER_SET_NAME"}
		for _, coll := range c.reportedCollations() {
			add(coll.name, coll.charset)
		}
	case "st_units_of_measure":
		rs.columns = []string{"UNIT_NAME", "UNIT_TYPE", "CONVERSION_FACTOR", "DESCRIPTION"}
		for _, u := range spatialUnits {
			add(u.name, "LINEAR", u.factor, "")
		}
	case "keywords":
		rs.columns = []string{"WORD", "RESERVED"}
		words, reserved := query.MySQLKeywords() // MySQL 8.4's list, not the lexer's
		for i, w := range words {
			r := int64(0)
			if reserved[i] {
				r = 1
			}
			add(w, r)
		}
	case "character_sets":
		rs.columns = []string{"CHARACTER_SET_NAME", "DEFAULT_COLLATE_NAME", "DESCRIPTION", "MAXLEN"}
		for _, cs := range mysqlCharacterSets {
			def := cs.defaultCollation
			if cs.name == "utf8mb4" {
				def = c.utf8mb4DefaultCollation()
			}
			add(cs.name, def, cs.description, cs.maxLen)
		}
	case "session_status", "global_status":
		rs.columns = []string{"VARIABLE_NAME", "VARIABLE_VALUE"}
		if fn, _ := c.statusProvider.Load().(func(bool) [][2]string); fn != nil {
			session, _ := boundUserVariables().(SessionStatusReader)
			for _, kv := range fn(table == "global_status") {
				if v, ok := sessionStatusValue(session, table, kv[0]); ok {
					kv[1] = strconv.FormatInt(v, 10) // the session's own count
				}
				add(kv[0], kv[1])
			}
		}
	case "routines":
		// MySQL's columns; Workbench, DBeaver and mysqldump read them.
		rs.columns = []string{"SPECIFIC_NAME", "ROUTINE_CATALOG", "ROUTINE_SCHEMA", "ROUTINE_NAME", "ROUTINE_TYPE",
			"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH", "NUMERIC_PRECISION", "NUMERIC_SCALE",
			"DATETIME_PRECISION", "CHARACTER_SET_NAME", "COLLATION_NAME", "DTD_IDENTIFIER", "ROUTINE_BODY",
			"ROUTINE_DEFINITION", "EXTERNAL_NAME", "EXTERNAL_LANGUAGE", "PARAMETER_STYLE", "IS_DETERMINISTIC",
			"SQL_DATA_ACCESS", "SQL_PATH", "SECURITY_TYPE", "CREATED", "LAST_ALTERED", "SQL_MODE", "ROUTINE_COMMENT",
			"DEFINER", "CHARACTER_SET_CLIENT", "COLLATION_CONNECTION", "DATABASE_COLLATION"}
		dbColl := c.DatabaseCollation()
		for _, r := range c.routineDefinitions() {
			var dataType, dtd interface{} = "", nil
			var charLen, octetLen, precision, scale, dtPrecision, charset, collation interface{}
			if r.returns != "" {
				dtd = r.returns
				if d, ok := mysqlDeclaredColumnType(r.returns); ok {
					dataType, dtd = d.dataType, d.columnType
					charLen, precision, scale, dtPrecision = d.charLen, d.precision, d.scale, d.datetimePrecision
					if charLen != nil && !binaryDataType(d.dataType) {
						charset, collation = collationCharset(dbColl), dbColl
						octetLen = octetLengthForCharset(d.dataType, charLen, charset)
					}
				} else {
					dataType = strings.Fields(r.returns)[0]
				}
			}
			created := catalogEpoch
			if r.created > 0 {
				created = time.Unix(r.created, 0).UTC().Format("2006-01-02 15:04:05")
			}
			deterministic, access := routineCharacteristics(r.sql)
			comment, security := routineCommentSecurity(r.sql)
			client, connection := c.creationCharsetLocked("proc:" + r.key)
			add(r.name, informationSchemaCatalog, schema, r.name, r.kind, dataType, charLen, octetLen, precision, scale,
				dtPrecision, charset, collation, dtd, "SQL", r.body, nil, "SQL", "SQL", deterministic, access, nil,
				security, created, created, r.sqlMode, comment, "root@localhost", client, connection, dbColl)
		}
	case "triggers":
		rs.columns = []string{"TRIGGER_CATALOG", "TRIGGER_SCHEMA", "TRIGGER_NAME", "EVENT_MANIPULATION",
			"EVENT_OBJECT_CATALOG", "EVENT_OBJECT_SCHEMA", "EVENT_OBJECT_TABLE", "ACTION_ORDER", "ACTION_CONDITION",
			"ACTION_STATEMENT", "ACTION_ORIENTATION", "ACTION_TIMING", "ACTION_REFERENCE_OLD_TABLE",
			"ACTION_REFERENCE_NEW_TABLE", "ACTION_REFERENCE_OLD_ROW", "ACTION_REFERENCE_NEW_ROW", "CREATED", "SQL_MODE", "DEFINER",
			"CHARACTER_SET_CLIENT", "COLLATION_CONNECTION", "DATABASE_COLLATION"}
		// ACTION_ORDER counts a table's triggers of one timing and event
		// in firing order (triggerOrderKey); CREATED has MySQL's two fractional digits.
		trs := c.triggerDefinitions()
		sort.SliceStable(trs, func(i, j int) bool {
			if trs[i].table != trs[j].table {
				return trs[i].table < trs[j].table
			}
			if oi, oj := c.triggerOrderKey(trs[i].name), c.triggerOrderKey(trs[j].name); oi != oj {
				return oi < oj
			}
			return trs[i].created < trs[j].created
		})
		order := map[string]int64{}
		dbColl := c.DatabaseCollation()
		for _, tr := range trs {
			key := tr.table + "\x00" + tr.timing + "\x00" + tr.event
			client, connection := c.creationCharsetLocked("trg:" + tr.name)
			order[key]++
			var created interface{} = catalogEpoch
			if tr.created > 0 {
				created = time.Unix(0, tr.created).UTC().Format("2006-01-02 15:04:05.00")
			}
			add(informationSchemaCatalog, schema, tr.name, tr.event, informationSchemaCatalog, schema, tr.table,
				order[key], nil, tr.body, "ROW", tr.timing, nil, nil, "OLD", "NEW", created, tr.sqlMode, "root@localhost",
				client, connection, dbColl)
		}
	case "innodb_tables":
		// Live table metadata in MySQL 8.4 INNODB_TABLES layout.
		rs.columns = []string{
			"TABLE_ID", "NAME", "FLAG", "N_COLS", "SPACE",
			"ROW_FORMAT", "ZIP_PAGE_SIZE", "SPACE_TYPE", "INSTANT_COLS", "TOTAL_ROW_VERSIONS",
		}
		for i, t := range sorted {
			if t.Temporary {
				continue
			}
			rowFmt := t.RowFormat
			if rowFmt == "" {
				rowFmt = "Dynamic"
			}
			add(
				// N_COLS counts InnoDB's three hidden columns (DB_ROW_ID,
				// DB_TRX_ID, DB_ROLL_PTR), as MySQL reports it.
				int64(i+1), schema+"/"+t.Name, int64(33), int64(len(t.Columns)+3), int64(i+1),
				rowFmt, int64(0), "Single", int64(0), int64(0),
			)
		}
	case "innodb_indexes":
		// Live index metadata in MySQL 8.4 INNODB_INDEXES layout.
		rs.columns = []string{
			"INDEX_ID", "NAME", "TABLE_ID", "TYPE", "N_FIELDS", "PAGE_NO", "SPACE", "MERGE_THRESHOLD",
		}
		idxID := int64(1)
		for i, t := range sorted {
			if t.Temporary {
				continue
			}
			tableID := int64(i + 1)
			spaceID := tableID
			if len(t.PrimaryKey) > 0 {
				add(idxID, "PRIMARY", tableID, int64(3), int64(len(t.PrimaryKey)), int64(0), spaceID, int64(50))
				idxID++
			}
			for _, idx := range c.indexes {
				if idx == nil || !strings.EqualFold(idx.TableName, t.Name) || idx.Hidden {
					continue
				}
				idxType := int64(0) // secondary
				if idx.Unique {
					idxType = 2
				}
				if idx.Spatial {
					idxType = 64
				}
				add(idxID, idx.DisplayName(), tableID, idxType, int64(len(idx.Columns)), int64(0), spaceID, int64(50))
				idxID++
			}
			for _, fts := range c.ftsIndexes {
				if fts == nil || !strings.EqualFold(fts.TableName, t.Name) {
					continue
				}
				add(idxID, fts.DisplayName(), tableID, int64(32), int64(len(fts.Columns)), int64(0), spaceID, int64(50))
				idxID++
			}
		}
	case "setup_consumers":
		// Serves performance_schema.setup_consumers (rewritten in parser.go).
		rs.columns = []string{"NAME", "ENABLED"}
		add("events_statements_current", "NO")
		add("events_statements_history", "NO")
		add("events_statements_history_long", "NO")
		add("global_instrumentation", "YES")
		add("thread_instrumentation", "YES")
		add("statements_digest", "NO")
	case "innodb_trx":
		// No InnoDB transaction list (monitoring tools and pt-kill read
		// it; a missing table failed them with 1146): an empty set with
		// InnoDB's columns.
		// InnoDB names its columns in lower case (trx_id).
		rs.columns = []string{"trx_id", "trx_state", "trx_started", "trx_requested_lock_id", "trx_wait_started",
			"trx_weight", "trx_mysql_thread_id", "trx_query", "trx_operation_state", "trx_tables_in_use",
			"trx_tables_locked", "trx_lock_structs", "trx_lock_memory_bytes", "trx_rows_locked", "trx_rows_modified",
			"trx_concurrency_tickets", "trx_isolation_level", "trx_unique_checks", "trx_foreign_key_checks",
			"trx_last_foreign_key_error", "trx_adaptive_hash_latched", "trx_adaptive_hash_timeout", "trx_is_read_only",
			"trx_autocommit_non_locking", "trx_schedule_weight"}
	case "files":
		// No tablespace files: mysqldump reads it (for NDB undo logs).
		rs.columns = []string{"FILE_ID", "FILE_NAME", "FILE_TYPE", "TABLESPACE_NAME", "TABLE_CATALOG",
			"TABLE_SCHEMA", "TABLE_NAME", "LOGFILE_GROUP_NAME", "LOGFILE_GROUP_NUMBER", "ENGINE",
			"FULLTEXT_KEYS", "DELETED_ROWS", "UPDATE_COUNT", "FREE_EXTENTS", "TOTAL_EXTENTS", "EXTENT_SIZE",
			"INITIAL_SIZE", "MAXIMUM_SIZE", "AUTOEXTEND_SIZE", "CREATION_TIME", "LAST_UPDATE_TIME",
			"LAST_ACCESS_TIME", "RECOVER_TIME", "TRANSACTION_COUNTER", "VERSION", "ROW_FORMAT", "TABLE_ROWS",
			"AVG_ROW_LENGTH", "DATA_LENGTH", "MAX_DATA_LENGTH", "INDEX_LENGTH", "DATA_FREE", "CREATE_TIME",
			"UPDATE_TIME", "CHECK_TIME", "CHECKSUM", "STATUS", "EXTRA"}
	case "column_statistics":
		// mysqldump reads it unless --column-statistics=0 and dumps each
		// histogram as ANALYZE TABLE ... USING DATA.
		rs.columns = []string{"SCHEMA_NAME", "TABLE_NAME", "COLUMN_NAME", "HISTOGRAM"}
		for _, t := range c.sortedTables() {
			if t.Temporary || len(t.Histograms) == 0 {
				continue
			}
			names := make([]string, 0, len(t.Histograms))
			for name := range t.Histograms {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				add(schema, t.Name, name, query.JSONText(t.Histograms[name]))
			}
		}
	case "events":
		rs.columns = []string{"EVENT_CATALOG", "EVENT_SCHEMA", "EVENT_NAME", "DEFINER", "TIME_ZONE", "EVENT_BODY",
			"EVENT_DEFINITION", "EVENT_TYPE", "EXECUTE_AT", "INTERVAL_VALUE", "INTERVAL_FIELD", "SQL_MODE", "STARTS",
			"ENDS", "STATUS", "ON_COMPLETION", "CREATED", "LAST_ALTERED", "LAST_EXECUTED", "EVENT_COMMENT",
			"ORIGINATOR", "CHARACTER_SET_CLIENT", "COLLATION_CONNECTION", "DATABASE_COLLATION"}
		for _, ev := range c.eventsLocked() {
			eventType, status, completion := "RECURRING", "ENABLED", "NOT PRESERVE"
			var executeAt, intervalValue, intervalField, starts, ends, lastExecuted interface{}
			if ev.At != "" {
				eventType, executeAt = "ONE TIME", ev.At
			} else {
				intervalValue, intervalField = strconv.FormatInt(ev.Every, 10), ev.Unit
				starts = ev.Starts
				if ev.Ends != "" {
					ends = ev.Ends
				}
			}
			if ev.Disabled {
				status = "DISABLED"
			}
			if ev.Preserve {
				completion = "PRESERVE"
			}
			if ev.LastExecuted != "" {
				lastExecuted = ev.LastExecuted
			}
			client, connection := c.EventCharsets(ev)
			add(informationSchemaCatalog, schema, ev.Name, "root@localhost", ev.TimeZone, "SQL", ev.Body, eventType,
				executeAt, intervalValue, intervalField, EventSQLMode(ev), starts, ends, status, completion, ev.Created,
				ev.Altered, lastExecuted, ev.Comment, int64(1), client, connection, c.DatabaseCollation())
		}
	case "parameters":
		// Procedure and function parameters (a function's return value is
		// position 0 without mode or name), as MySQL lists them.
		rs.columns = []string{"SPECIFIC_CATALOG", "SPECIFIC_SCHEMA", "SPECIFIC_NAME", "ORDINAL_POSITION",
			"PARAMETER_MODE", "PARAMETER_NAME", "DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH",
			"NUMERIC_PRECISION", "NUMERIC_SCALE", "DATETIME_PRECISION", "CHARACTER_SET_NAME", "COLLATION_NAME",
			"DTD_IDENTIFIER", "ROUTINE_TYPE"}
		addParam := func(routine, kind string, pos int64, mode, name interface{}, typeText string) {
			// A CHARSET/COLLATE clause is not part of DTD_IDENTIFIER: it
			// names CHARACTER_SET_NAME and COLLATION_NAME.
			declCharset, declCollation := "", ""
			for _, m := range routineTypeCharset.FindAllStringSubmatch(typeText, -1) {
				if strings.EqualFold(m[1], "COLLATE") {
					declCollation = strings.ToLower(m[2])
				} else {
					declCharset = strings.ToLower(m[2])
				}
			}
			typeText = strings.TrimSpace(routineTypeCharset.ReplaceAllString(typeText, ""))
			d, ok := mysqlDeclaredColumnType(typeText)
			if !ok {
				d = declaredColumnType{dataType: strings.ToLower(typeText), columnType: strings.ToLower(typeText)}
			}
			var charset, collation interface{}
			if d.charLen != nil {
				charset, collation = "utf8mb4", DefaultCollation
				if declCharset != "" {
					charset, collation = declCharset, query.CharsetDefaultCollation(declCharset)
				}
				if declCollation != "" {
					collation = declCollation
				}
			}
			add(informationSchemaCatalog, schema, routine, pos, mode, name, d.dataType, d.charLen, octetLengthFor(d.dataType, d.charLen),
				d.precision, d.scale, d.datetimePrecision, charset, collation, d.columnType, kind)
		}
		for _, stmt := range c.sortedRoutines() {
			kind := "PROCEDURE"
			if stmt.IsFunction {
				kind = "FUNCTION"
				addParam(stmt.Name, kind, 0, nil, nil, stmt.ReturnType)
			}
			for i, prm := range stmt.Params {
				if prm == nil {
					continue
				}
				var mode interface{} = "IN"
				switch {
				case prm.Mode == query.TokenOut:
					mode = "OUT"
				case prm.Mode == query.TokenInout:
					mode = "INOUT"
				}
				typeText := prm.TypeText
				if typeText == "" {
					typeText = procedureParamTypeSQL(prm.Type)
				}
				addParam(stmt.Name, kind, int64(i+1), mode, prm.Name, typeText)
			}
		}
	case "processlist":
		// The server's connections the session may see (Friendica reads
		// it to find its own running queries); SHOW PROCESSLIST is
		// answered by the protocol from the same source.
		rs.columns = []string{"ID", "USER", "HOST", "DB", "COMMAND", "TIME", "STATE", "INFO"}
		if procs := c.currentSchemaView().processes; procs != nil {
			rs.rows = append(rs.rows, procs()...)
		}
	case "threads":
		// Serves performance_schema.threads (rewritten in parser.go) with MySQL 8.4
		// column layout backed by live connection processlist rows.
		rs.columns = []string{
			"THREAD_ID", "NAME", "TYPE", "PROCESSLIST_ID", "PROCESSLIST_USER",
			"PROCESSLIST_HOST", "PROCESSLIST_DB", "PROCESSLIST_COMMAND",
			"PROCESSLIST_TIME", "PROCESSLIST_STATE", "PROCESSLIST_INFO",
			"PARENT_THREAD_ID", "ROLE", "INSTRUMENTED", "HISTORY",
			"CONNECTION_TYPE", "THREAD_OS_ID", "RESOURCE_GROUP",
			"EXECUTION_ENGINE", "CONTROLLED_MEMORY", "MAX_CONTROLLED_MEMORY",
			"TOTAL_MEMORY", "MAX_TOTAL_MEMORY", "TELEMETRY_ACTIVE",
		}
		if procs := c.currentSchemaView().processes; procs != nil {
			for i, p := range procs() {
				if len(p) < 8 {
					continue
				}
				threadID := int64(i + 1)
				if id, ok := p[0].(int64); ok && id > 0 {
					threadID = id
				}
				add(
					threadID, "thread/sql/one_connection", "FOREGROUND",
					p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7],
					nil, nil, "YES", "YES", "TCP/IP", nil, "USR_default",
					"PRIMARY", int64(0), int64(0), int64(0), int64(0), "NO",
				)
			}
		}
	case "session_connect_attrs":
		// Serves performance_schema.session_connect_attrs (rewritten in parser.go).
		rs.columns = []string{"PROCESSLIST_ID", "ATTR_NAME", "ATTR_VALUE", "ORDINAL_POSITION"}
		if attrs := c.currentSchemaView().connectAttrs; attrs != nil {
			rs.rows = append(rs.rows, attrs()...)
		}
	case "session_account_connect_attrs":
		// Serves performance_schema.session_account_connect_attrs (rewritten in parser.go).
		rs.columns = []string{"PROCESSLIST_ID", "ATTR_NAME", "ATTR_VALUE", "ORDINAL_POSITION"}
		if attrs := c.currentSchemaView().accountConnectAttrs; attrs != nil {
			rs.rows = append(rs.rows, attrs()...)
		}
	case "events_statements_summary_global_by_event_name":
		// Serves performance_schema.events_statements_summary_global_by_event_name
		// (rewritten in parser.go), backed by live statusProvider Com_* counters.
		rs.columns = []string{
			"EVENT_NAME", "COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT",
			"AVG_TIMER_WAIT", "MAX_TIMER_WAIT", "SUM_LOCK_TIME", "SUM_ERRORS",
			"SUM_WARNINGS", "SUM_ROWS_AFFECTED", "SUM_ROWS_SENT", "SUM_ROWS_EXAMINED",
			"SUM_CREATED_TMP_DISK_TABLES", "SUM_CREATED_TMP_TABLES",
			"SUM_SELECT_FULL_JOIN", "SUM_SELECT_FULL_RANGE_JOIN", "SUM_SELECT_RANGE",
			"SUM_SELECT_RANGE_CHECK", "SUM_SELECT_SCAN", "SUM_SORT_MERGE_PASSES",
			"SUM_SORT_RANGE", "SUM_SORT_ROWS", "SUM_SORT_SCAN",
			"SUM_NO_INDEX_USED", "SUM_NO_GOOD_INDEX_USED", "SUM_CPU_TIME",
			"MAX_CONTROLLED_MEMORY", "MAX_TOTAL_MEMORY", "COUNT_SECONDARY",
		}
		if fn, _ := c.statusProvider.Load().(func(bool) [][2]string); fn != nil {
			stats := make(map[string]int64)
			for _, kv := range fn(true) {
				var v int64
				if _, err := fmt.Sscanf(kv[1], "%d", &v); err == nil {
					stats[kv[0]] = v
				}
			}
			stmtEvents := []struct {
				eventName string
				statusKey string
				rowsAff   int64
				fullJoin  int64
				selScan   int64
			}{
				{"statement/sql/select", "Com_select", 0, stats["Select_full_join"], stats["Select_scan"]},
				{"statement/sql/insert", "Com_insert", stats["Innodb_rows_inserted"], 0, 0},
				{"statement/sql/update", "Com_update", stats["Innodb_rows_updated"], 0, 0},
				{"statement/sql/delete", "Com_delete", stats["Innodb_rows_deleted"], 0, 0},
				{"statement/sql/create_table", "Com_create_table", 0, 0, 0},
				{"statement/sql/drop_table", "Com_drop_table", 0, 0, 0},
				{"statement/sql/alter_table", "Com_alter_table", 0, 0, 0},
				{"statement/sql/begin", "Com_begin", 0, 0, 0},
				{"statement/sql/commit", "Com_commit", 0, 0, 0},
				{"statement/sql/rollback", "Com_rollback", 0, 0, 0},
				{"statement/sql/show_status", "Com_show_status", 0, 0, 0},
			}
			for _, ev := range stmtEvents {
				add(
					ev.eventName, stats[ev.statusKey], int64(0), int64(0),
					int64(0), int64(0), int64(0), int64(0),
					int64(0), ev.rowsAff, int64(0), int64(0),
					int64(0), int64(0),
					ev.fullJoin, int64(0), int64(0),
					int64(0), ev.selScan, int64(0),
					int64(0), int64(0), int64(0),
					ev.selScan, int64(0), int64(0),
					int64(0), int64(0), int64(0),
				)
			}
		}
	case "partitions":
		// MySQL's columns (Atlas reads PARTITION_DESCRIPTION): one row
		// per partition, and one row of NULL partition columns for an
		// unpartitioned table.
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "PARTITION_NAME", "SUBPARTITION_NAME",
			"PARTITION_ORDINAL_POSITION", "SUBPARTITION_ORDINAL_POSITION", "PARTITION_METHOD", "SUBPARTITION_METHOD",
			"PARTITION_EXPRESSION", "SUBPARTITION_EXPRESSION", "PARTITION_DESCRIPTION", "TABLE_ROWS", "AVG_ROW_LENGTH",
			"DATA_LENGTH", "MAX_DATA_LENGTH", "INDEX_LENGTH", "DATA_FREE", "CREATE_TIME", "UPDATE_TIME", "CHECK_TIME",
			"CHECKSUM", "PARTITION_COMMENT", "NODEGROUP", "TABLESPACE_NAME"}
		for _, t := range sorted {
			if t.Temporary {
				continue
			}
			rows := c.estimatedTableRows(t)
			var created interface{}
			if t.CreatedAt > 0 {
				created = time.Unix(0, t.CreatedAt).UTC().Format("2006-01-02 15:04:05")
			}
			if t.Partition == nil || len(t.Partition.Partitions) == 0 {
				rs.rows = append(rs.rows, []interface{}{informationSchemaCatalog, schema, t.Name, nil, nil, nil, nil, nil, nil,
					nil, nil, nil, rows, int64(0), int64(16384), int64(0), int64(0), int64(0), created, nil, nil, nil, "", nil, nil})
				continue
			}
			method := map[query.PartitionType]string{query.PartitionTypeRange: "RANGE", query.PartitionTypeList: "LIST",
				query.PartitionTypeHash: "HASH", query.PartitionTypeKey: "KEY"}[t.Partition.Type]
			switch {
			case t.Partition.Linear:
				method = "LINEAR " + method
			case t.Partition.ColumnsForm:
				method += " COLUMNS"
			}
			cols := t.Partition.Columns
			if len(cols) == 0 && t.Partition.Column != "" {
				cols = []string{t.Partition.Column}
			}
			var expr interface{}
			if len(cols) > 0 {
				quoted := make([]string, len(cols))
				for i, col := range cols {
					quoted[i] = mysqlQuote(col)
				}
				expr = strings.Join(quoted, ",")
			}
			if t.Partition.Expr != "" {
				expr = mysqlGeneratedText(t.Partition.Expr) // year(`created`), as MySQL writes it
			}
			for i, p := range t.Partition.Partitions {
				var desc interface{}
				switch {
				case t.Partition.Type == query.PartitionTypeRange && len(p.Bounds) > 0:
					desc = partitionBoundsText(p.Bounds)
				case t.Partition.Type == query.PartitionTypeRange:
					desc = strconv.FormatInt(p.MaxValue, 10)
					switch {
					case p.MaxValue == 1<<63-1 || p.IsMax:
						desc = "MAXVALUE"
					case p.Bound != "":
						desc = "'" + p.Bound + "'"
					}
				case t.Partition.Type == query.PartitionTypeList && len(p.ListKeys) > 0:
					desc = partitionListText(p.ListKeys, len(t.Partition.Columns) > 1)
				}
				// TABLE_ROWS: the partition tree's live rows (it read 0, then
				// counted deleted rows' tombstones).
				var partRows int64
				if tree := c.tableTrees[t.Name+":"+p.Name]; tree != nil {
					if n, ok, err := countLiveRowsLocked(tree); ok && err == nil {
						partRows = n
					} else {
						partRows = int64(tree.Size())
					}
				}
				rs.rows = append(rs.rows, []interface{}{informationSchemaCatalog, schema, t.Name, p.Name, nil, int64(i + 1), nil,
					method, nil, expr, nil, desc, partRows, int64(0), int64(16384), int64(0), int64(0),
					int64(0), created, nil, nil, nil, p.Comment, "default", nil})
			}
		}
	default:
		if more, ok, err := c.informationSchemaMoreResult(table, schema, only); ok {
			return more, err
		}
		return nil, fmt.Errorf("table 'information_schema.%s' not found", table)
	}
	switch table {
	case "columns":
		sortInformationSchemaRows(rs, "COLUMN_NAME")
	case "statistics":
		sortInformationSchemaRows(rs, "INDEX_NAME")
	}
	return rs, nil
}

// sortInformationSchemaRows orders a table's rows by the name in column
// nameCol, ignoring case, keeping the order of rows with the same name
// (an index's columns): MySQL 8 reads COLUMNS and STATISTICS through the
// data dictionary's (table, name) keys, so a query without ORDER BY lists
// a table's columns and indexes by name, not by position. Directus showed
// a table's fields in that order.
func sortInformationSchemaRows(rs *cteResultSet, nameCol string) {
	tableIdx, nameIdx := -1, -1
	for i, col := range rs.columns {
		switch col {
		case "TABLE_NAME":
			tableIdx = i
		case nameCol:
			nameIdx = i
		}
	}
	if tableIdx < 0 || nameIdx < 0 {
		return
	}
	text := func(row []interface{}, i int) string {
		s, _ := row[i].(string)
		return s
	}
	sort.SliceStable(rs.rows, func(a, b int) bool {
		ra, rb := rs.rows[a], rs.rows[b]
		if ta, tb := text(ra, tableIdx), text(rb, tableIdx); ta != tb {
			return ta < tb
		}
		return strings.ToLower(text(ra, nameIdx)) < strings.ToLower(text(rb, nameIdx))
	})
}

// columnDefaultValue is COLUMN_DEFAULT for a column's DEFAULT text: NULL
// without a default or for DEFAULT NULL, a string literal's value without
// quotes, other expressions as written.
func columnDefaultValue(def string) interface{} {
	switch {
	case def == "" || strings.EqualFold(def, "NULL"):
		return nil
	case strings.EqualFold(def, "TRUE"): // MySQL stores BOOLEAN defaults as 1/0
		return "1"
	case strings.EqualFold(def, "FALSE"):
		return "0"
	case len(def) >= 2 && def[0] == '\'' && def[len(def)-1] == '\'':
		// The stored text is SQL ('it''s', 'a\\b'): read it as the lexer does.
		if toks, err := query.Tokenize(def); err == nil && len(toks) >= 1 && toks[0].Type == query.TokenString &&
			(len(toks) == 1 || toks[1].Type == query.TokenEOF) {
			return toks[0].Literal
		}
		return strings.ReplaceAll(def[1:len(def)-1], "''", "'")
	}
	return def
}

// sortedTables returns the tables (and collections) the session may see,
// by name. Callers hold c.mu.
func (c *Catalog) sortedTables() []*TableDef {
	visible := c.currentSchemaView().visible
	out := make([]*TableDef, 0, len(c.tables))
	for _, t := range c.tables {
		if visible == nil || visible(t.Name) {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// sortedViewNames returns the names of the views the session may see, in
// order. Callers hold c.mu.
func (c *Catalog) sortedViewNames() []string {
	visible := c.currentSchemaView().visible
	out := make([]string, 0, len(c.views))
	for name := range c.views {
		if visible == nil || visible(name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// tableKey is one key of a table: PRIMARY, a unique column or an index.
type tableKey struct {
	name     string
	columns  []string
	options  []string // IndexDef.ColumnOptions
	unique   bool
	fullText bool
	spatial  bool   // SPATIAL KEY
	comment  string // the index's COMMENT
	// invisible: an INVISIBLE key; parser: a FULLTEXT key's WITH PARSER.
	invisible bool
	parser    string
}

// referencedKeyName is the name of the parent key a foreign key's
// referenced columns use (REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_NAME):
// a unique key on exactly those columns, else the first key starting with
// them. It was always PRIMARY, also for a key referencing a UNIQUE column.
func referencedKeyName(keys []tableKey, refCols []string) string {
	matches := func(k tableKey, exact bool) bool {
		if len(k.columns) < len(refCols) || (exact && len(k.columns) != len(refCols)) {
			return false
		}
		for i, col := range refCols {
			if !strings.EqualFold(k.columns[i], col) {
				return false
			}
		}
		return true
	}
	for _, k := range keys {
		if k.unique && !k.fullText && matches(k, true) {
			return k.name
		}
	}
	for _, k := range keys {
		if !k.fullText && matches(k, false) {
			return k.name
		}
	}
	return ""
}

// KeyPartOption is keyPartOption for SHOW INDEX.
func KeyPartOption(options []string, i int) (subPart interface{}, collation string) {
	return keyPartOption(options, i)
}

// keyPartOption splits a key part's option text ("(10) DESC") into its
// prefix length (nil without one) and MySQL's COLLATION ("A" or "D").
func keyPartOption(options []string, i int) (subPart interface{}, collation string) {
	collation = "A"
	if i >= len(options) {
		return nil, collation
	}
	opt := options[i]
	if strings.HasSuffix(opt, " DESC") {
		collation = "D"
		opt = strings.TrimSuffix(opt, " DESC")
	}
	if strings.HasPrefix(opt, "(") && strings.HasSuffix(opt, ")") {
		if n, err := strconv.ParseInt(opt[1:len(opt)-1], 10, 64); err == nil {
			subPart = n
		}
	}
	return subPart, collation
}

// sortTableIndexes orders a table's indexes as MySQL lists them: UNIQUE
// keys whose columns are all NOT NULL, other UNIQUE keys, then the rest,
// each group in creation order (IndexDef.Seq; by name for indexes from
// before it was recorded).
func sortTableIndexes(t *TableDef, indexes []*IndexDef) {
	sort.SliceStable(indexes, func(i, j int) bool { return indexKeyLess(t, indexes[i], indexes[j]) })
}

// ImplicitIndexFor is the display name of table's generated foreign key
// index over exactly columns, or "".
func (c *Catalog) ImplicitIndexFor(table string, columns []string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, idx := range c.indexes {
		if !idx.Implicit || !strings.EqualFold(idx.TableName, table) || len(idx.Columns) != len(columns) {
			continue
		}
		same := true
		for i := range columns {
			if !strings.EqualFold(idx.Columns[i], columns[i]) {
				same = false
				break
			}
		}
		if same {
			return idx.DisplayName()
		}
	}
	return ""
}

// OrderTableIndexes gives table's indexes named in order (display names)
// that order among themselves: their Seqs are reassigned in it, the
// others keep theirs.
func (c *Catalog) OrderTableIndexes(table string, order []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var listed []*IndexDef
	seen := map[*IndexDef]bool{}
	for _, name := range order {
		for _, idx := range c.indexes {
			if !seen[idx] && strings.EqualFold(idx.TableName, table) && strings.EqualFold(idx.DisplayName(), name) {
				listed = append(listed, idx)
				seen[idx] = true
				break
			}
		}
	}
	if len(listed) < 2 {
		return
	}
	if c.isCurrentTxnActive() {
		old := make(map[string]int64, len(listed))
		for _, idx := range listed {
			old[idx.Name] = idx.Seq
		}
		c.appendUndoEntry(undoEntry{action: undoIndexOrder, tableName: table, oldIndexSeqs: old})
	}
	seqs := make([]int64, len(listed))
	for i, idx := range listed {
		seqs[i] = idx.Seq
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for i := range seqs {
		if i > 0 && seqs[i] <= seqs[i-1] {
			seqs[i] = seqs[i-1] + 1
		}
		listed[i].Seq = seqs[i]
	}
}

// freezeIndexOrderLocked renumbers t's indexes' Seq in their current key
// order, before an ALTER TABLE changes what that order depends on (column
// nullability, the primary key). MySQL sorts the keys again from the
// order it stored, keeping ties in that order: a UNIQUE key whose column
// became NOT NULL and then nullable again stays ahead of the nullable
// keys it passed, while sorting by creation moved it back (Huginn's
// index_users_on_username). Callers hold c.mu exclusively.
func (c *Catalog) freezeIndexOrderLocked(t *TableDef) {
	var indexes []*IndexDef
	for _, idx := range c.indexes {
		if strings.EqualFold(idx.TableName, t.Name) {
			indexes = append(indexes, idx)
		}
	}
	if len(indexes) < 2 {
		return
	}
	if c.isCurrentTxnActive() {
		// A failed ALTER TABLE restores the order with the indexes it
		// dropped (MODIFY after a DROP INDEX reordered the others).
		old := make(map[string]int64, len(indexes))
		for _, idx := range indexes {
			old[idx.Name] = idx.Seq
		}
		c.appendUndoEntry(undoEntry{action: undoIndexOrder, tableName: t.Name, oldIndexSeqs: old})
	}
	sortTableIndexes(t, indexes)
	seqs := make([]int64, len(indexes))
	for i, idx := range indexes {
		seqs[i] = idx.Seq
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for i := range seqs {
		if i > 0 && seqs[i] <= seqs[i-1] {
			seqs[i] = seqs[i-1] + 1
		}
		indexes[i].Seq = seqs[i]
	}
}

// indexKeyLess orders two of t's indexes as sortTableIndexes does.
func indexKeyLess(t *TableDef, a, b *IndexDef) bool {
	group := func(idx *IndexDef) int {
		if !idx.Unique {
			return 2
		}
		if idx.NullPart {
			return 1
		}
		for _, name := range idx.Columns {
			col := columnByName(t, name)
			if col == nil || !(col.NotNull || col.PrimaryKey || containsFold(t.PrimaryKey, name)) {
				return 1
			}
		}
		return 0
	}
	if ga, gb := group(a), group(b); ga != gb {
		return ga < gb
	}
	// Keys over virtual generated columns (functional indexes included)
	// come after the others, as MySQL's sort_keys orders them.
	if va, vb := virtualColumnKey(t, a), virtualColumnKey(t, b); va != vb {
		return vb
	}
	if a.Seq != b.Seq {
		return a.Seq < b.Seq
	}
	return a.Name < b.Name
}

// sortIndexSnapshots orders a statement's index snapshot as MySQL orders
// the table's keys, so the first UNIQUE key a row violates - the one the
// duplicate key error names - is MySQL's (map order made it random).
func sortIndexSnapshots(t *TableDef, s []indexSnapshot) {
	if len(s) < 2 {
		return
	}
	sort.SliceStable(s, func(i, j int) bool { return indexKeyLess(t, s[i].def, s[j].def) })
}

// tableKeys lists t's keys as MySQL does: PRIMARY first, then indexes; a
// column-level UNIQUE without an index of its own is a key named after
// the column. Callers hold c.mu.
func (c *Catalog) tableKeys(t *TableDef) []tableKey {
	var keys []tableKey
	if len(t.PrimaryKey) > 0 {
		var options []string
		if len(t.PrimaryKeyOptions) == len(t.PrimaryKey) {
			options = t.PrimaryKeyOptions
		}
		keys = append(keys, tableKey{name: "PRIMARY", columns: t.PrimaryKey, unique: true, options: options})
	}
	var indexes []*IndexDef
	for _, idx := range c.indexes {
		if !idx.Hidden && strings.EqualFold(idx.TableName, t.Name) {
			indexes = append(indexes, idx)
		}
	}
	sortTableIndexes(t, indexes)
	covered := map[string]bool{}
	for _, idx := range indexes {
		keys = append(keys, tableKey{name: idx.DisplayName(), columns: idx.Columns, options: idx.ColumnOptions, unique: idx.Unique, spatial: idx.Spatial, comment: idx.Comment, invisible: idx.Invisible})
		if idx.Unique && len(idx.Columns) == 1 {
			covered[toLowerFast(idx.Columns[0])] = true
		}
	}
	for _, col := range t.Columns {
		if col.Unique && !col.PrimaryKey && !covered[toLowerFast(col.Name)] {
			keys = append(keys, tableKey{name: col.Name, columns: []string{col.Name}, unique: true})
		}
	}
	// FULLTEXT keys come last, as in MySQL's SHOW CREATE TABLE.
	var fts []*FTSIndexDef
	for _, idx := range c.ftsIndexes {
		if idx != nil && strings.EqualFold(idx.TableName, t.Name) {
			fts = append(fts, idx)
		}
	}
	sort.Slice(fts, func(i, j int) bool { return fts[i].Name < fts[j].Name })
	for _, idx := range fts {
		keys = append(keys, tableKey{name: idx.DisplayName(), columns: idx.Columns, fullText: true, parser: idx.Parser, comment: idx.Comment})
	}
	return keys
}

// columnKeyFrom is COLUMN_KEY of col, given the table's keys (tableKeys):
// PRI, UNI (a single-column unique key), MUL (first column of another
// index) or "".
func columnKeyFrom(t *TableDef, col ColumnDef, keys []tableKey) string {
	if col.PrimaryKey || containsFold(t.PrimaryKey, col.Name) {
		return "PRI"
	}
	if len(t.PrimaryKey) == 0 {
		// Without a primary key InnoDB takes the first UNIQUE key whose
		// columns are all NOT NULL as one, and MySQL reports its columns
		// as PRI (Laravel's cache and sessions tables).
		for _, k := range keys {
			if k.unique && !k.fullText && keyColumnsNotNull(t, k.columns) {
				if containsFold(k.columns, col.Name) {
					return "PRI"
				}
				break
			}
		}
	}
	key := ""
	for _, k := range keys {
		if len(k.columns) == 0 || !strings.EqualFold(k.columns[0], col.Name) {
			continue
		}
		if k.unique && len(k.columns) == 1 {
			return "UNI"
		}
		key = "MUL"
	}
	return key
}

// keyColumnsNotNull reports whether every column of a key is NOT NULL.
func keyColumnsNotNull(t *TableDef, cols []string) bool {
	for _, name := range cols {
		col := columnByName(t, name)
		if col == nil || !col.NotNull {
			return false
		}
	}
	return len(cols) > 0
}

type checkConstraint struct {
	name, clause string
	notEnforced  bool
}

// enforcedText is information_schema's ENFORCED value of the check.
func (c checkConstraint) enforcedText() string {
	if c.notEnforced {
		return "NO"
	}
	return "YES"
}

// checksByName is tableChecks ordered by name, ignoring case, as MySQL
// lists a table's CHECK constraints (SHOW CREATE TABLE,
// information_schema); tableChecks' own order is positional and other
// code relies on it.
func checksByName(t *TableDef) []checkConstraint {
	out := tableChecks(t)
	sort.SliceStable(out, func(i, j int) bool { return strings.ToLower(out[i].name) < strings.ToLower(out[j].name) })
	return out
}

// tableChecks lists t's CHECK constraints (table and column level), with
// MySQL-style generated names for unnamed ones.
func tableChecks(t *TableDef) []checkConstraint {
	var out []checkConstraint
	n := 0
	taken := map[string]bool{}
	for _, col := range t.Columns {
		if col.CheckName != "" {
			taken[strings.ToLower(col.CheckName)] = true
		}
	}
	for _, chk := range t.Checks {
		if chk.Name != "" {
			taken[strings.ToLower(chk.Name)] = true
		}
	}
	name := func(given string) string {
		// Only unnamed constraints take a number, as in MySQL
		// (CHECK (a), CONSTRAINT x CHECK (b), CHECK (c) -> t_chk_1, x,
		// t_chk_2).
		if given != "" {
			return given
		}
		for {
			n++
			// A frozen or user-given name takes its number (freezeCheckNames).
			if generated := fmt.Sprintf("%s_chk_%d", checkTableName(t), n); !taken[strings.ToLower(generated)] {
				return generated
			}
		}
	}
	for _, col := range t.Columns {
		if clause := declaredCheck(col); clause != "" {
			out = append(out, checkConstraint{name: name(col.CheckName), clause: clause})
		}
	}
	for _, chk := range t.Checks {
		out = append(out, checkConstraint{name: name(chk.Name), clause: chk.CheckStr, notEnforced: chk.NotEnforced})
	}
	return out
}

// declaredCheck is a column's CHECK clause without the check its type
// implies (UNSIGNED: col >= 0, ENUM: col IN (...)), which the parser folds
// into the column CHECK; the type itself states that rule.
func declaredCheck(col ColumnDef) string {
	return DeclaredCheck(col)
}

// DeclaredCheck is declaredCheck for schema writers outside the catalog,
// which print a column's declared type (SQLType) and must not repeat the
// check it implies.
func DeclaredCheck(col ColumnDef) string {
	implicit := implicitTypeCheck(col)
	// Checks stored before identifiers were quoted lack the backticks.
	stored, bare := col.CheckStr, strings.ReplaceAll(implicit, "`", "")
	switch {
	case implicit == "":
		return col.CheckStr
	case stored == implicit || stored == bare:
		return ""
	case strings.HasPrefix(stored, "(") && strings.HasSuffix(stored, " AND "+implicit+")"):
		return stored[1 : len(stored)-len(" AND "+implicit+")")]
	case strings.HasPrefix(stored, "(") && strings.HasSuffix(stored, " AND "+bare+")"):
		return stored[1 : len(stored)-len(" AND "+bare+")")]
	}
	return col.CheckStr
}

// implicitTypeCheck renders the check a column's declared type implies, as
// stored in CheckStr, or "" when it implies none.
func implicitTypeCheck(col ColumnDef) string {
	upper := strings.ToUpper(col.SQLType)
	if !strings.Contains(upper, "UNSIGNED") && !strings.HasPrefix(upper, "ENUM") {
		return ""
	}
	stmt, err := query.Parse("CREATE TABLE t (" + mysqlQuote(col.Name) + " " + col.SQLType + ")")
	if err != nil {
		return ""
	}
	create, ok := stmt.(*query.CreateTableStmt)
	if !ok || len(create.Columns) != 1 || create.Columns[0].Check == nil {
		return ""
	}
	return exprToSQL(create.Columns[0].Check)
}

// foreignKeyName is the constraint name, or MySQL's generated one for
// t.ForeignKeys[i]: t_ibfk_N, N counting the unnamed keys up to it (a
// named key before it takes no number: MySQL calls the unnamed key of
// (CONSTRAINT fk_c FOREIGN KEY ..., FOREIGN KEY ...) t_ibfk_1).
func foreignKeyName(t *TableDef, fk ForeignKeyDef, i int) string {
	if fk.Name != "" {
		return fk.Name
	}
	n := 0
	for j := 0; j <= i && j < len(t.ForeignKeys); j++ {
		if t.ForeignKeys[j].Name == "" {
			n++
		}
	}
	if n == 0 {
		n = i + 1
	}
	return fmt.Sprintf("%s_ibfk_%d", t.Name, n)
}

func referentialRule(action string) string {
	if action == "" {
		return "NO ACTION"
	}
	return strings.ToUpper(action)
}

func columnByName(t *TableDef, name string) *ColumnDef {
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, name) {
			return &t.Columns[i]
		}
	}
	return nil
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

// mysqlColumnType maps a column type to MySQL's DATA_TYPE with its
// character length or numeric precision and scale.
func mysqlColumnType(colType string) (dataType string, charLen, precision, scale interface{}) {
	switch strings.ToUpper(colType) {
	case "INTEGER", "INT", "BIGINT":
		return "bigint", nil, int64(19), int64(0)
	case "REAL", "FLOAT", "DOUBLE", "DECIMAL", "NUMERIC":
		return "double", nil, int64(22), nil
	case "BOOLEAN", "BOOL":
		return "tinyint", nil, int64(3), int64(0)
	case "BLOB":
		return "blob", nil, nil, nil
	case "JSON":
		return "json", nil, nil, nil
	case "DATE":
		return "date", nil, nil, nil
	case "DATETIME", "TIMESTAMP":
		return strings.ToLower(colType), nil, nil, nil
	case "TIME":
		return "time", nil, nil, nil
	}
	return "text", int64(65535), nil, nil
}

// declaredColumnType is a column's declared type as information_schema
// describes it.
type declaredColumnType struct {
	dataType, columnType                         string
	charLen, precision, scale, datetimePrecision interface{}
}

// mysqlDeclaredColumnType describes a declared type (ColumnDef.SQLType)
// the way MySQL's information_schema does: DATA_TYPE "varchar",
// COLUMN_TYPE "varchar(255)", CHARACTER_MAXIMUM_LENGTH 255. ok is false
// for an empty type (columns created before it was recorded).
func mysqlDeclaredColumnType(sqlType string) (declaredColumnType, bool) {
	if sqlType == "" {
		return declaredColumnType{}, false
	}
	base, args := sqlType, ""
	if i := strings.IndexByte(sqlType, '('); i >= 0 {
		base = sqlType[:i]
		if j := strings.LastIndexByte(sqlType, ')'); j > i {
			args = sqlType[i+1 : j]
		}
	}
	unsigned := strings.Contains(strings.ToUpper(sqlType[len(base):]), "UNSIGNED") || strings.Contains(strings.ToUpper(base), " UNSIGNED")
	base = strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(base)), " ZEROFILL")
	base = strings.TrimSpace(strings.TrimSuffix(base, " UNSIGNED"))
	base = strings.TrimSpace(strings.TrimSuffix(base, " PRECISION")) // DOUBLE PRECISION
	d := declaredColumnType{dataType: strings.ToLower(base), columnType: lowerOutsideQuotes(sqlType)}
	if (base == "DATETIME" || base == "TIMESTAMP" || base == "TIME") && strings.TrimSpace(args) == "0" {
		// A zero precision is the bare type, as MySQL shows it:
		// TIMESTAMP(0) (Prisma's migrations) is timestamp, so schema
		// diffs against MySQL see no change.
		if j := strings.LastIndexByte(sqlType, ')'); j >= 0 {
			d.columnType = strings.ToLower(base) + lowerOutsideQuotes(sqlType[j+1:])
		}
	}
	argInt := func(i int) interface{} {
		parts := strings.Split(args, ",")
		if i < len(parts) {
			if n, err := strconv.ParseInt(strings.TrimSpace(parts[i]), 10, 64); err == nil {
				return n
			}
		}
		return nil
	}
	intDigits := map[string]int64{"TINYINT": 3, "SMALLINT": 5, "MEDIUMINT": 7, "INT": 10, "INTEGER": 10, "BIGINT": 19}
	if base == "TEXT" || base == "BLOB" {
		// TEXT(n) and BLOB(n) are the smallest type holding n characters
		// (4 bytes each in utf8mb4) or n bytes: BLOB(250) is tinyblob,
		// TEXT(70000) mediumtext, as MySQL reports them.
		if n, ok := argInt(0).(int64); ok {
			bytes := n
			if base == "TEXT" {
				bytes = n * 4
			}
			prefix := ""
			switch {
			case bytes <= 255:
				prefix = "tiny"
			case bytes <= 65535:
			case bytes <= 16777215:
				prefix = "medium"
			default:
				prefix = "long"
			}
			sized := prefix + strings.ToLower(base)
			rest := ""
			if j := strings.LastIndexByte(sqlType, ')'); j >= 0 {
				rest = strings.ToLower(sqlType[j+1:])
			}
			base = strings.ToUpper(sized)
			d.dataType, d.columnType = sized, sized+rest
		}
	}
	switch base {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT":
		if base == "INTEGER" {
			// MySQL's INTEGER is INT. (Both keep the engine's 64-bit range
			// on write; reporting INTEGER as bigint made ORMs that declare
			// INTEGER columns - Prisma's Int - read them back as BigInt.)
			base = "INT"
			d.dataType, d.columnType = "int", strings.Replace(d.columnType, "integer", "int", 1)
		}
		// MySQL 8 drops integer display widths, except TINYINT(1) and
		// with ZEROFILL: int(11) is int.
		if args != "" && !(base == "TINYINT" && strings.TrimSpace(args) == "1") && !strings.Contains(strings.ToUpper(sqlType), "ZEROFILL") {
			if i := strings.IndexByte(d.columnType, '('); i >= 0 {
				if j := strings.IndexByte(d.columnType[i:], ')'); j > 0 {
					d.columnType = d.columnType[:i] + d.columnType[i+j+1:]
				}
			}
		}
		if args == "" && strings.Contains(strings.ToUpper(sqlType), "ZEROFILL") {
			// ZEROFILL shows the display width, the type's by default:
			// INT ZEROFILL is int(10) unsigned zerofill.
			if w, ok := ZerofillWidth(sqlType); ok {
				name := strings.ToLower(base)
				d.columnType = name + "(" + strconv.Itoa(w) + ")" + strings.TrimPrefix(d.columnType, name)
			}
		}
		digits := intDigits[base]
		if base == "BIGINT" && unsigned {
			digits = 20
		}
		d.precision, d.scale = digits, int64(0)
	case "SERIAL":
		d.dataType, d.columnType, d.precision, d.scale = "bigint", "bigint unsigned", int64(20), int64(0)
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		d.dataType = "decimal"
		d.precision, d.scale = int64(10), int64(0)
		if p := argInt(0); p != nil {
			d.precision = p
		}
		if sc := argInt(1); sc != nil {
			d.scale = sc
		}
		// MySQL writes the precision and scale out: DECIMAL is
		// decimal(10,0), NUMERIC(5) decimal(5,0).
		suffix := ""
		if j := strings.LastIndexByte(sqlType, ')'); j >= 0 && strings.Contains(sqlType, "(") {
			suffix = sqlType[j+1:]
		} else {
			suffix = sqlType[len(strings.TrimRight(strings.Fields(sqlType)[0], " ")):]
		}
		d.columnType = fmt.Sprintf("decimal(%d,%d)", d.precision, d.scale) + strings.ToLower(suffix)
	case "FLOAT", "REAL", "DOUBLE":
		// MySQL's names: REAL and DOUBLE PRECISION are double, FLOAT(p)
		// is double past 24 bits of precision and float otherwise; only
		// the (M,D) form keeps its arguments. Kimai's DOUBLE PRECISION
		// columns were reported as "double precision".
		name := "double"
		if base == "FLOAT" {
			name = "float"
			if p, ok := argInt(0).(int64); ok && !strings.Contains(args, ",") && p > 24 {
				name = "double"
			}
		}
		d.dataType, d.precision = name, int64(22)
		if name == "float" {
			d.precision = int64(12)
		}
		d.columnType = name
		if strings.Contains(args, ",") {
			d.columnType += "(" + strings.ReplaceAll(args, " ", "") + ")"
			if m, ok := argInt(0).(int64); ok {
				d.precision = m
			}
			if sc := argInt(1); sc != nil {
				d.scale = sc
			}
		}
		if unsigned {
			d.columnType += " unsigned"
		}
		if strings.Contains(strings.ToUpper(sqlType), "ZEROFILL") {
			d.columnType += " zerofill"
		}
	case "BOOL", "BOOLEAN":
		d.dataType, d.columnType, d.precision, d.scale = "tinyint", "tinyint(1)", int64(3), int64(0)
	case "CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "CHARACTER", "VARCHAR2":
		if base != "CHAR" && base != "VARCHAR" {
			d.dataType = "varchar"
			if base == "NCHAR" || base == "CHARACTER" {
				d.dataType = "char"
			}
			d.columnType = d.dataType
			if args != "" {
				d.columnType += "(" + args + ")"
			}
		}
		d.charLen = int64(1)
		if n := argInt(0); n != nil {
			d.charLen = n
		} else if d.dataType == "char" && !strings.Contains(d.columnType, "(") {
			d.columnType = strings.Replace(d.columnType, "char", "char(1)", 1) // CHAR is CHAR(1)
		}
	case "TINYTEXT":
		d.charLen = int64(255)
	case "TEXT":
		d.charLen = int64(65535)
	case "MEDIUMTEXT":
		d.charLen = int64(16777215)
	case "LONGTEXT", "CLOB", "STRING":
		d.dataType, d.columnType, d.charLen = "longtext", "longtext", int64(4294967295)
	case "ENUM", "SET":
		// ENUM: the longest member; SET: every member joined by commas
		// (MySQL's 'p,q' is 3; it was the longest member).
		longest, total := int64(0), int64(0)
		members := strings.Split(args, ",")
		for _, v := range members {
			n := int64(utf8.RuneCountInString(strings.Trim(strings.TrimSpace(v), "'")))
			total += n
			if n > longest {
				longest = n
			}
		}
		d.charLen = longest
		if base == "SET" {
			d.charLen = total + int64(len(members)-1)
		}
	case "DATETIME", "TIMESTAMP", "TIME":
		d.datetimePrecision = int64(0)
		if p := argInt(0); p != nil {
			d.datetimePrecision = p
		}
	case "BINARY", "VARBINARY":
		// Lengths in bytes (Prisma reads them; BINARY is BINARY(1)).
		d.charLen = int64(1)
		if n := argInt(0); n != nil {
			d.charLen = n
		} else if base == "BINARY" {
			d.columnType = strings.Replace(d.columnType, "binary", "binary(1)", 1)
		}
	case "BIT":
		// NUMERIC_PRECISION is the width: Prisma's introspection panicked
		// on a bit(1) column with NULL there (Metabase, OpenEMR).
		d.precision = int64(1)
		if n := argInt(0); n != nil {
			d.precision = n
		} else {
			d.columnType = strings.Replace(d.columnType, "bit", "bit(1)", 1)
		}
	case "TINYBLOB":
		d.charLen = int64(255)
	case "BLOB":
		d.charLen = int64(65535)
	case "MEDIUMBLOB":
		d.charLen = int64(16777215)
	case "LONGBLOB":
		d.charLen = int64(4294967295)
	case "DATE", "YEAR", "JSON":
	case "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMCOLLECTION":
		d.columnType = d.dataType // SRID n is not part of the type
	case "GEOMETRYCOLLECTION":
		d.dataType, d.columnType = "geomcollection", "geomcollection" // MySQL 8's name
	default:
		return declaredColumnType{}, false
	}
	if unsigned && !strings.HasSuffix(d.columnType, " unsigned") && !strings.HasSuffix(d.columnType, " unsigned zerofill") {
		d.columnType = strings.TrimSuffix(d.columnType, " unsigned") + " unsigned"
	}
	return d, true
}

// octetLengthFor is CHARACTER_OCTET_LENGTH: a TEXT type's limit is in
// bytes already (TEXT is 65535 for both, as in MySQL), other character
// types take four bytes a character (utf8mb4).
// mysqlGenerationExpression is GENERATION_EXPRESSION: the expression with
// backquoted column names, "" for an ordinary column.
func mysqlGenerationExpression(text string) string {
	if text == "" {
		return ""
	}
	return MySQLEscapedExpression(mysqlGeneratedText(text))
}

var expressionEscaper = strings.NewReplacer(`\`, `\\`, "'", `\'`)

// MySQLEscapedExpression is an expression as MySQL lists it in
// GENERATION_EXPRESSION, CHECK_CLAUSE, STATISTICS.EXPRESSION and SHOW
// INDEX: backslashes doubled and quotes backslash-escaped
// (concat(_utf8mb4\'it\\\'s\') for 'it\'s'); only the quotes were
// escaped, in GENERATION_EXPRESSION alone.
func MySQLEscapedExpression(text string) string {
	return expressionEscaper.Replace(text)
}

// columnInfoValues are a column's information_schema.COLUMNS values.
type columnInfoValues struct {
	def                                                              interface{}
	nullable, dataType, columnType, extra                            string
	charLen, precision, scale, datetimePrecision, charset, collation interface{}
}

// columnInfo works out a table column's COLUMNS values.
func columnInfo(t *TableDef, col *ColumnDef) columnInfoValues {
	var ci columnInfoValues
	ci.dataType, ci.charLen, ci.precision, ci.scale = mysqlColumnType(col.Type)
	ci.columnType = ci.dataType
	if d, ok := mysqlDeclaredColumnType(col.SQLType); ok {
		ci.dataType, ci.columnType, ci.charLen, ci.precision, ci.scale, ci.datetimePrecision =
			d.dataType, d.columnType, d.charLen, d.precision, d.scale, d.datetimePrecision
	}
	ci.nullable = "YES"
	if col.NotNull || col.PrimaryKey || containsFold(t.PrimaryKey, col.Name) {
		ci.nullable = "NO"
	}
	def, generated := mysqlColumnDefault(col)
	ci.def = def
	if ci.charLen != nil && !binaryDataType(ci.dataType) {
		coll := tableCollation(t)
		if col.Collation != "" {
			coll = col.Collation
		}
		ci.charset, ci.collation = collationCharset(coll), coll
	}
	if col.AutoIncrement {
		ci.extra = "auto_increment"
	}
	if generated {
		ci.extra = "DEFAULT_GENERATED"
	}
	if col.OnUpdate != "" {
		ci.extra = strings.TrimSpace(ci.extra + " on update " + mysqlTemporalFunction(col.OnUpdate))
	}
	if col.Generated != "" {
		// The declared kind, as MySQL reports it (every generated column
		// is stored here; a VIRTUAL one read STORED GENERATED).
		ci.extra = "STORED GENERATED"
		if strings.EqualFold(col.GeneratedKind, "VIRTUAL") {
			ci.extra = "VIRTUAL GENERATED"
		}
	}
	if col.Invisible {
		ci.extra = strings.TrimSpace(ci.extra + " INVISIBLE")
	}
	return ci
}

// viewColumnOrigin is the table column a view column reads, if any.
type viewColumnOrigin struct {
	table    *TableDef
	col      *ColumnDef
	nullable bool // read through the outer side of a join
}

// viewColumnOrigins resolves each select item of a view that is a plain
// column reference to the base-table column it reads. Callers hold c.mu.
func (c *Catalog) viewColumnOrigins(view *query.SelectStmt) []viewColumnOrigin {
	if view == nil || view.From == nil {
		return nil
	}
	type src struct {
		alias    string
		table    *TableDef
		nullable bool
	}
	var srcs []src
	addRef := func(ref *query.TableRef, nullable bool) bool {
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			return false
		}
		t := c.tables[ref.Name]
		if t == nil {
			return false
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		srcs = append(srcs, src{alias: alias, table: t, nullable: nullable})
		return true
	}
	if !addRef(view.From, false) {
		return nil
	}
	for _, j := range view.Joins {
		if j == nil {
			continue
		}
		if j.Type == query.TokenRight || j.Type == query.TokenFull {
			for i := range srcs {
				srcs[i].nullable = true
			}
		}
		if !addRef(j.Table, j.Type == query.TokenLeft || j.Type == query.TokenFull) {
			return nil
		}
	}
	find := func(qualifier, name string) viewColumnOrigin {
		var found viewColumnOrigin
		n := 0
		for _, s := range srcs {
			if qualifier != "" && !strings.EqualFold(qualifier, s.alias) {
				continue
			}
			if col := columnByName(s.table, name); col != nil {
				found = viewColumnOrigin{table: s.table, col: col, nullable: s.nullable}
				n++
			}
		}
		if n != 1 {
			return viewColumnOrigin{}
		}
		return found
	}
	if len(view.Columns) == 1 {
		if star, ok := view.Columns[0].(*query.StarExpr); ok {
			// SELECT * [FROM a JOIN b]: each source's visible columns, in
			// order, as the view lists them.
			var out []viewColumnOrigin
			for _, s := range srcs {
				if star.Table != "" && !strings.EqualFold(star.Table, s.alias) {
					continue
				}
				for ci := range s.table.Columns {
					col := &s.table.Columns[ci]
					if col.Hidden || col.Invisible {
						continue
					}
					out = append(out, viewColumnOrigin{table: s.table, col: col, nullable: s.nullable})
				}
			}
			return out
		}
	}
	out := make([]viewColumnOrigin, len(view.Columns))
	for i, expr := range view.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		switch e := expr.(type) {
		case *query.Identifier:
			out[i] = find("", e.Name)
		case *query.QualifiedIdentifier:
			out[i] = find(e.Table, e.Column)
		}
	}
	return out
}

func octetLengthFor(dataType string, charLen interface{}) interface{} {
	switch strings.ToLower(dataType) {
	case "tinytext", "text", "mediumtext", "longtext", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return charLen // bytes already
	}
	return octetLength(charLen)
}

// octetLengthForCharset is octetLengthFor with utf8mb3's 3 bytes a
// character.
func octetLengthForCharset(dataType string, charLen, charset interface{}) interface{} {
	if cs, _ := charset.(string); cs == "utf8mb3" {
		if n, ok := charLen.(int64); ok {
			switch strings.ToLower(dataType) {
			case "tinytext", "text", "mediumtext", "longtext":
				return n
			}
			return n * 3
		}
	}
	return octetLengthFor(dataType, charLen)
}

func octetLength(charLen interface{}) interface{} {
	if n, ok := charLen.(int64); ok {
		return n * 4
	}
	return nil
}

// knownSystemVariables lists the server variables systemVariableValue
// knows, for SHOW VARIABLES and information_schema.*_VARIABLES.
var knownSystemVariables = []string{
	"auto_increment_increment", "auto_increment_offset", "autocommit",
	"character_set_client", "character_set_connection", "character_set_database",
	"character_set_results", "character_set_server", "character_set_system", "character_set_filesystem",
	"collation_connection", "collation_database", "collation_server",
	"foreign_key_checks", "have_query_cache", "init_connect", "interactive_timeout",
	"license", "lower_case_table_names", "max_allowed_packet", "max_connections",
	"net_buffer_length", "net_read_timeout", "net_write_timeout", "performance_schema",
	"query_cache_size", "query_cache_type", "read_only", "sql_mode", "sql_select_limit",
	"system_time_zone", "time_zone", "transaction_isolation", "transaction_read_only",
	"tx_isolation", "tx_read_only", "unique_checks", "version", "version_comment",
	"wait_timeout",
	// serverInfoVariable
	"authentication_policy", "basedir", "binlog_format", "datadir", "default_authentication_plugin",
	"default_storage_engine", "default_tmp_storage_engine", "default_week_format",
	"div_precision_increment", "enforce_gtid_consistency", "event_scheduler",
	"explicit_defaults_for_timestamp", "general_log", "group_concat_max_len", "gtid_mode",
	"have_ssl", "hostname", "innodb_buffer_pool_size", "innodb_lock_wait_timeout",
	"innodb_version", "lock_wait_timeout", "log_bin", "long_query_time", "max_execution_time",
	"max_user_connections", "port", "protocol_version", "server_id", "server_uuid",
	"session_track_gtids", "session_track_schema", "session_track_state_change",
	"session_track_system_variables", "session_track_transaction_info",
	"slow_query_log", "socket", "sql_auto_is_null", "sql_quote_show_create", "sql_safe_updates",
	"ssl_cipher", "super_read_only", "table_open_cache", "version_compile_machine",
	"version_compile_os",
	"max_heap_table_size", "tmp_table_size", "sort_buffer_size", "join_buffer_size",
	"read_buffer_size", "thread_cache_size", "open_files_limit", "max_prepared_stmt_count",
	"max_sp_recursion_depth", "innodb_file_per_table", "innodb_strict_mode", "local_infile",
	"innodb_flush_log_at_trx_commit", "sync_binlog", "innodb_default_row_format",
	"innodb_page_size", "restrict_fk_on_non_standard_key", "sql_require_primary_key", "require_secure_transport", "secure_file_priv",
}

// ShowVariableValue is a variable's value as SHOW VARIABLES writes it:
// switches as ON/OFF, where @@x reads 1/0 (Moodle requires
// innodb_file_per_table to read ON).
func ShowVariableValue(name, value string) string {
	if mysqlBooleanVariables[strings.ToLower(name)] {
		switch strings.ToUpper(value) {
		case "1", "TRUE":
			return "ON"
		case "0", "FALSE":
			return "OFF"
		}
	}
	return value
}

// mysqlBooleanVariables are the switches SHOW VARIABLES and
// information_schema.*_VARIABLES list as ON/OFF (every variable MySQL
// 8.4's SHOW VARIABLES writes so).
var mysqlBooleanVariables = map[string]bool{
	"activate_all_roles_on_login":                      true,
	"auto_generate_certs":                              true,
	"autocommit":                                       true,
	"automatic_sp_privileges":                          true,
	"big_tables":                                       true,
	"binlog_direct_non_transactional_updates":          true,
	"binlog_encryption":                                true,
	"binlog_expire_logs_auto_purge":                    true,
	"binlog_gtid_simple_recovery":                      true,
	"binlog_order_commits":                             true,
	"binlog_rotate_encryption_master_key_at_startup":   true,
	"binlog_rows_query_log_events":                     true,
	"binlog_transaction_compression":                   true,
	"caching_sha2_password_auto_generate_rsa_keys":     true,
	"check_proxy_users":                                true,
	"core_file":                                        true,
	"create_admin_listener_thread":                     true,
	"default_table_encryption":                         true,
	"disconnect_on_expired_password":                   true,
	"end_markers_in_json":                              true,
	"explicit_defaults_for_timestamp":                  true,
	"flush":                                            true,
	"foreign_key_checks":                               true,
	"general_log":                                      true,
	"global_connection_memory_tracking":                true,
	"innodb_adaptive_flushing":                         true,
	"innodb_adaptive_hash_index":                       true,
	"innodb_api_disable_rowlock":                       true,
	"innodb_api_enable_binlog":                         true,
	"innodb_api_enable_mdl":                            true,
	"innodb_buffer_pool_dump_at_shutdown":              true,
	"innodb_buffer_pool_dump_now":                      true,
	"innodb_buffer_pool_in_core_file":                  true,
	"innodb_buffer_pool_load_abort":                    true,
	"innodb_buffer_pool_load_at_startup":               true,
	"innodb_buffer_pool_load_now":                      true,
	"innodb_cmp_per_index_enabled":                     true,
	"innodb_deadlock_detect":                           true,
	"innodb_dedicated_server":                          true,
	"innodb_disable_sort_file_cache":                   true,
	"innodb_extend_and_initialize":                     true,
	"innodb_file_per_table":                            true,
	"innodb_flush_sync":                                true,
	"innodb_force_load_corrupted":                      true,
	"innodb_ft_enable_diag_print":                      true,
	"innodb_ft_enable_stopword":                        true,
	"innodb_log_checksums":                             true,
	"innodb_log_compressed_pages":                      true,
	"innodb_log_writer_threads":                        true,
	"innodb_optimize_fulltext_only":                    true,
	"innodb_print_all_deadlocks":                       true,
	"innodb_print_ddl_logs":                            true,
	"innodb_random_read_ahead":                         true,
	"innodb_read_only":                                 true,
	"innodb_redo_log_encrypt":                          true,
	"innodb_rollback_on_timeout":                       true,
	"innodb_stats_auto_recalc":                         true,
	"innodb_stats_include_delete_marked":               true,
	"innodb_stats_on_metadata":                         true,
	"innodb_stats_persistent":                          true,
	"innodb_status_output":                             true,
	"innodb_status_output_locks":                       true,
	"innodb_strict_mode":                               true,
	"innodb_table_locks":                               true,
	"innodb_undo_log_encrypt":                          true,
	"innodb_undo_log_truncate":                         true,
	"innodb_use_fdatasync":                             true,
	"innodb_use_native_aio":                            true,
	"innodb_validate_tablespace_paths":                 true,
	"keep_files_on_create":                             true,
	"keyring_operations":                               true,
	"large_files_support":                              true,
	"large_pages":                                      true,
	"local_infile":                                     true,
	"locked_in_memory":                                 true,
	"log_bin":                                          true,
	"log_bin_trust_function_creators":                  true,
	"log_queries_not_using_indexes":                    true,
	"log_raw":                                          true,
	"log_replica_updates":                              true,
	"log_slave_updates":                                true,
	"log_slow_admin_statements":                        true,
	"log_slow_extra":                                   true,
	"log_slow_replica_statements":                      true,
	"log_slow_slave_statements":                        true,
	"log_statements_unsafe_for_binlog":                 true,
	"low_priority_updates":                             true,
	"lower_case_file_system":                           true,
	"master_verify_checksum":                           true,
	"myisam_use_mmap":                                  true,
	"mysql_native_password_proxy_users":                true,
	"mysqlx_enable_hello_notice":                       true,
	"offline_mode":                                     true,
	"old_alter_table":                                  true,
	"partial_revokes":                                  true,
	"password_require_current":                         true,
	"performance_schema":                               true,
	"performance_schema_show_processlist":              true,
	"persist_sensitive_variables_in_plaintext":         true,
	"persisted_globals_load":                           true,
	"print_identified_with_as_hex":                     true,
	"profiling":                                        true,
	"pseudo_replica_mode":                              true,
	"pseudo_slave_mode":                                true,
	"read_only":                                        true,
	"relay_log_purge":                                  true,
	"relay_log_recovery":                               true,
	"replica_allow_batching":                           true,
	"replica_compressed_protocol":                      true,
	"replica_preserve_commit_order":                    true,
	"replica_sql_verify_checksum":                      true,
	"replication_optimize_for_static_plugin_config":    true,
	"replication_sender_observe_commit_only":           true,
	"require_row_format":                               true,
	"require_secure_transport":                         true,
	"restrict_fk_on_non_standard_key":                  true,
	"select_into_disk_sync":                            true,
	"session_track_schema":                             true,
	"session_track_state_change":                       true,
	"sha256_password_auto_generate_rsa_keys":           true,
	"sha256_password_proxy_users":                      true,
	"show_create_table_skip_secondary_engine":          true,
	"show_create_table_verbosity":                      true,
	"show_gipk_in_create_table_and_information_schema": true,
	"skip_external_locking":                            true,
	"skip_name_resolve":                                true,
	"skip_networking":                                  true,
	"skip_replica_start":                               true,
	"skip_show_database":                               true,
	"skip_slave_start":                                 true,
	"slave_allow_batching":                             true,
	"slave_compressed_protocol":                        true,
	"slave_preserve_commit_order":                      true,
	"slave_sql_verify_checksum":                        true,
	"slow_query_log":                                   true,
	"source_verify_checksum":                           true,
	"sql_auto_is_null":                                 true,
	"sql_big_selects":                                  true,
	"sql_buffer_result":                                true,
	"sql_generate_invisible_primary_key":               true,
	"sql_log_bin":                                      true,
	"sql_log_off":                                      true,
	"sql_notes":                                        true,
	"sql_quote_show_create":                            true,
	"sql_require_primary_key":                          true,
	"sql_safe_updates":                                 true,
	"sql_warnings":                                     true,
	"ssl_session_cache_mode":                           true,
	"super_read_only":                                  true,
	"table_encryption_privilege_check":                 true,
	"temptable_use_mmap":                               true,
	"tls_certificates_enforced_validation":             true,
	"transaction_allow_batching":                       true,
	"transaction_read_only":                            true,
	"unique_checks":                                    true,
	"windowing_use_high_precision":                     true,
	"xa_detach_on_prepare":                             true,
}

// reportedCollations lists the collations information_schema reports:
// MySQL 8.4's, in its order, and after them any other collation a table
// or column declares, so a join of TABLES or COLUMNS with COLLATIONS
// keeps every row.
func (c *Catalog) reportedCollations() []mysqlCollation {
	out := append([]mysqlCollation(nil), mysqlCollations...)
	known := make(map[string]bool, len(out))
	for _, coll := range out {
		known[coll.name] = true
	}
	var extra []string
	note := func(name string) {
		if name != "" && !known[name] {
			known[name] = true
			extra = append(extra, name)
		}
	}
	for _, t := range c.sortedTables() {
		note(tableCollation(t))
		for _, col := range t.Columns {
			note(col.Collation)
		}
	}
	sort.Strings(extra)
	for _, name := range extra {
		out = append(out, mysqlCollation{name: name, charset: collationCharset(name), sortLen: collationSortlen(name),
			noPad: strings.Contains(name, "_0900_")})
	}
	return out
}

// mysqlColumnDefault is a column's COLUMN_DEFAULT as MySQL 8 reports it:
// CURRENT_TIMESTAMP (NOW(), CURRENT_TIMESTAMP()) as CURRENT_TIMESTAMP,
// a DECIMAL(p,s) number with s decimals, and generated reports an
// expression default (EXTRA DEFAULT_GENERATED).
func mysqlColumnDefault(col *ColumnDef) (interface{}, bool) {
	if bits, ok := mysqlBitDefault(col); ok {
		return bits, false
	}
	if col.DefaultIsExpr && strings.EqualFold(col.Default, "NULL") {
		return nil, true // DEFAULT (NULL): an expression default of NULL
	}
	if col.DefaultIsExpr && col.Default != "" {
		// An expression default reads as MySQL's canonical text,
		// backslashes doubled and quotes backslash-escaped (MySQL's own
		// quirk): _utf8mb4\'x\'.
		return MySQLEscapedExpression(mysqlGeneratedText(col.Default)), true
	}
	if _, value, ok := literalDefaultTexts(col); ok {
		return value, false // INT DEFAULT 0x41 is 65, BINARY(4) DEFAULT 1.5 0x312E35
	}
	if text, ok := temporalDefaultText(col); ok {
		return strings.ReplaceAll(text, "''", "'"), false // 2024-01-02 for DATE '2024-1-2'
	}
	def := columnDefaultValue(col.Default)
	text, ok := def.(string)
	if ok && len(col.Default) >= 2 && col.Default[0] == '\'' {
		// A BINARY/VARBINARY column's default is reported in hex (0x6162;
		// '' is 0x), unpadded.
		if d, ok := mysqlDeclaredColumnType(col.SQLType); ok && d.dataType == "varbinary" && text == "" {
			return "", false // an empty VARBINARY default is '' (a BINARY(n) one is its zero padding, 0x)
		}
		if d, ok := mysqlDeclaredColumnType(col.SQLType); ok && (d.dataType == "binary" || d.dataType == "varbinary") {
			// Trailing 0x00 bytes (BINARY padding) are not shown: '\0\0' is 0x.
			return "0x" + strings.ToUpper(hex.EncodeToString([]byte(strings.TrimRight(text, "\x00")))), false
		}
		// A quoted number is stored in the column's type: DECIMAL(32,12)
		// DEFAULT '0' reads 0.000000000000 (Laravel quotes its defaults).
		if f, err := strconv.ParseFloat(text, 64); err == nil {
			if d, ok := mysqlDeclaredColumnType(col.SQLType); ok {
				if s, ok := d.scale.(int64); ok && d.dataType == "decimal" {
					return strconv.FormatFloat(f, 'f', int(s), 64), false
				}
				if d.dataType == "float" || d.dataType == "double" {
					if s, ok := d.scale.(int64); ok {
						return strconv.FormatFloat(f, 'f', int(s), 64), false
					}
					return strconv.FormatFloat(f, 'f', -1, 64), false // '0.0' is 0
				}
			}
		}
		return def, false
	}
	if !ok || col.Default == "" {
		return def, false
	}
	if ts := mysqlTemporalFunction(text); ts != text || strings.HasPrefix(strings.ToUpper(text), "CURRENT_") {
		return ts, true
	}
	if f, err := strconv.ParseFloat(text, 64); err == nil {
		if d, ok := mysqlDeclaredColumnType(col.SQLType); ok {
			if s, ok := d.scale.(int64); ok && d.dataType == "decimal" {
				return strconv.FormatFloat(f, 'f', int(s), 64), false
			}
			if d.dataType == "float" || d.dataType == "double" {
				if s, ok := d.scale.(int64); ok {
					return strconv.FormatFloat(f, 'f', int(s), 64), false
				}
				return strconv.FormatFloat(f, 'f', -1, 64), false // '0.0' is 0
			}
		}
		return text, false
	}
	switch strings.ToUpper(text) {
	case "1", "0", "TRUE", "FALSE":
		return def, false
	}
	return text, true
}

// lowerOutsideQuotes lower-cases a type's words but not its quoted
// values: enum('Yes','No') keeps its values' case.
func lowerOutsideQuotes(s string) string {
	b := []byte(s)
	inQuote := false
	for i, c := range b {
		switch {
		case c == '\'':
			inQuote = !inQuote
		case !inQuote && c >= 'A' && c <= 'Z':
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// mysqlTemporalFunction spells the current-time functions as MySQL lists
// them in defaults and ON UPDATE: CURRENT_TIMESTAMP[(n)].
func mysqlTemporalFunction(text string) string {
	upper := strings.ToUpper(strings.TrimSpace(text))
	for _, name := range []string{"CURRENT_TIMESTAMP", "NOW", "LOCALTIMESTAMP", "LOCALTIME"} {
		if upper == name || upper == name+"()" {
			return "CURRENT_TIMESTAMP"
		}
		if strings.HasPrefix(upper, name+"(") && strings.HasSuffix(upper, ")") {
			// CURRENT_TIMESTAMP(0) is CURRENT_TIMESTAMP, as MySQL lists it.
			if inner := strings.TrimSpace(upper[len(name)+1 : len(upper)-1]); inner == "0" {
				return "CURRENT_TIMESTAMP"
			}
			return "CURRENT_TIMESTAMP" + upper[len(name):]
		}
	}
	return text
}

// estimatedTableRows is TABLE_ROWS: the keys of the table's trees less
// the tombstones autovacuum counts. Like InnoDB's, it is an estimate
// (GUI clients show it as the table's size; NULL showed nothing).
// EstimatedTableRows is information_schema's TABLE_ROWS for a table (0
// when it does not exist), for SHOW INDEX's Cardinality.
func (c *Catalog) EstimatedTableRows(table string) int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return 0
	}
	return c.estimatedTableRows(t)
}

// tableStorageBytes is TABLES' DATA_LENGTH and INDEX_LENGTH: the size of
// the table tree's and its secondary index trees' last flushed
// serialization, at least InnoDB's 16 KiB page per tree (MySQL reports
// 16384 for an empty table). Callers hold c.mu.
func (c *Catalog) tableStorageBytes(t *TableDef) (data, index int64) {
	treeBytes := func(tree interface{}) int64 {
		n := int64(0)
		if sb, ok := tree.(interface{ SerializedBytes() int64 }); ok {
			n = sb.SerializedBytes()
		}
		if n < 16384 {
			n = 16384
		}
		return n
	}
	if tree, ok := c.tableTrees[t.Name]; ok {
		data = treeBytes(tree)
	} else {
		data = 16384
	}
	for name, idx := range c.indexes {
		if idx.TableName != t.Name {
			continue
		}
		if tree, ok := c.indexTrees[name]; ok {
			index += treeBytes(tree)
		}
	}
	return data, index
}

func (c *Catalog) estimatedTableRows(t *TableDef) int64 {
	var n int64
	if tree, ok := c.tableTrees[t.Name]; ok {
		n = int64(tree.Size())
	}
	if t.Partition != nil {
		for name, tree := range c.tableTrees {
			if strings.HasPrefix(name, t.Name+":") {
				n += int64(tree.Size())
			}
		}
	}
	c.vacuumMu.RLock()
	n -= c.deadTuples[t.Name]
	c.vacuumMu.RUnlock()
	if n < 0 {
		n = 0
	}
	return n
}

// informationSchemaFilterable are the information_schema tables whose
// TABLE_NAME column is the name of the table each row is built from.
var informationSchemaFilterable = map[string]bool{
	"tables": true, "columns": true, "statistics": true, "table_constraints": true,
	"key_column_usage": true, "referential_constraints": true,
	"tables_extensions": true, "columns_extensions": true, "table_constraints_extensions": true,
}

// informationSchemaTableFilter returns the table names (lower-cased) a
// query of one information_schema table restricts TABLE_NAME to with a
// top-level `TABLE_NAME = 'x'` or `TABLE_NAME IN ('x', ...)`, or nil. It is
// a superset: the WHERE is evaluated on the rows as before.
func informationSchemaTableFilter(stmt *query.SelectStmt, ref *query.TableRef, refs int) map[string]bool {
	if stmt == nil || stmt.Where == nil || refs != 1 {
		return nil
	}
	isTableName := func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.Identifier:
			return strings.EqualFold(x.Name, "TABLE_NAME")
		case *query.QualifiedIdentifier:
			return strings.EqualFold(x.Column, "TABLE_NAME") &&
				(strings.EqualFold(x.Table, ref.Alias) || strings.EqualFold(x.Table, ref.Name))
		}
		return false
	}
	for _, e := range whereConjuncts(stmt.Where) {
		switch x := e.(type) {
		case *query.BinaryExpr:
			if x.Operator != query.TokenEq {
				continue
			}
			l, r := x.Left, x.Right
			if !isTableName(l) {
				l, r = r, l
			}
			if lit, ok := r.(*query.StringLiteral); ok && isTableName(l) && !lit.Hex {
				return map[string]bool{strings.ToLower(lit.Value): true}
			}
		case *query.InExpr:
			if x.Not || x.Subquery != nil || !isTableName(x.Expr) || len(x.List) == 0 {
				continue
			}
			only := map[string]bool{}
			for _, item := range x.List {
				lit, ok := item.(*query.StringLiteral)
				if !ok || lit.Hex {
					only = nil
					break
				}
				only[strings.ToLower(lit.Value)] = true
			}
			if only != nil {
				return only
			}
		}
	}
	return nil
}

// whereConjuncts splits a condition into its top-level AND operands.
func whereConjuncts(where query.Expression) []query.Expression {
	var conjuncts []query.Expression
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenAnd {
			walk(b.Left)
			walk(b.Right)
			return
		}
		if e != nil {
			conjuncts = append(conjuncts, e)
		}
	}
	walk(where)
	return conjuncts
}

// informationSchemaNamedSchema returns the database name an
// information_schema query asks for with a top-level `<x>_SCHEMA = 'name'`
// (TABLE_SCHEMA, CONSTRAINT_SCHEMA, ...) when name is one of the
// database's recorded names (CREATE DATABASE, USE, the handshake), so the
// rows report that name. The engine holds one database that clients know
// by several names: a client connected without one asked for
// `table_schema = 'zabbix'` and found no tables (Zabbix's container then
// loaded its schema again on every start). Callers hold c.mu.
func (c *Catalog) informationSchemaNamedSchema(stmt *query.SelectStmt) string {
	if stmt == nil || stmt.Where == nil {
		return ""
	}
	isSchemaColumn := func(e query.Expression) bool {
		name := ""
		switch x := e.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			name = x.Column
		}
		return len(name) > len("_SCHEMA") && strings.EqualFold(name[len(name)-len("_SCHEMA"):], "_SCHEMA")
	}
	for _, e := range whereConjuncts(stmt.Where) {
		b, ok := e.(*query.BinaryExpr)
		if !ok || b.Operator != query.TokenEq {
			continue
		}
		l, r := b.Left, b.Right
		if !isSchemaColumn(l) {
			l, r = r, l
		}
		lit, ok := r.(*query.StringLiteral)
		if !ok || lit.Hex || !isSchemaColumn(l) {
			continue
		}
		for _, name := range c.schemaNamesLocked() {
			if strings.EqualFold(name, lit.Value) {
				return lit.Value
			}
		}
	}
	return ""
}

// collationSortlen is MySQL's SORTLEN of a collation (the bytes of sort
// key a character takes, by strnxfrm_multiply): 0 for the UCA 9.0.0
// collations, 8 for the older UCA ones, 1 for the rest.
func collationSortlen(name string) int64 {
	switch {
	case strings.Contains(name, "_0900_") && !strings.HasSuffix(name, "_bin"):
		return 0
	case strings.Contains(name, "_unicode_"), strings.HasSuffix(name, "_turkish_ci"):
		return 8
	}
	return 1
}

// routineHeader is a CREATE FUNCTION/PROCEDURE statement before its body.
var routineHeader = regexp.MustCompile(`(?is)^(.*?\))\s*(?:RETURNS\s+\S+(?:\s*\([^)]*\))?)?(.*?)(?:\bBEGIN\b|\bRETURN\b|$)`)

// routineCharacteristics reads IS_DETERMINISTIC and SQL_DATA_ACCESS from a
// routine's characteristics (DETERMINISTIC, READS SQL DATA, ...).
func routineCharacteristics(sql string) (deterministic, access string) {
	deterministic, access = "NO", "CONTAINS SQL"
	m := routineHeader.FindStringSubmatch(sql)
	if m == nil {
		return
	}
	h := " " + strings.ToUpper(strings.Join(strings.Fields(m[2]), " ")) + " "
	if strings.Contains(h, " DETERMINISTIC ") && !strings.Contains(h, " NOT DETERMINISTIC ") {
		deterministic = "YES"
	}
	for _, a := range []string{"NO SQL", "READS SQL DATA", "MODIFIES SQL DATA"} {
		if strings.Contains(h, " "+a+" ") {
			access = a
		}
	}
	return
}

// routineCommentSecurity reads ROUTINE_COMMENT and SECURITY_TYPE from a
// routine's characteristics (COMMENT 'text', SQL SECURITY INVOKER); the
// comment was always empty, so SHOW PROCEDURE STATUS and tools lost it.
func routineCommentSecurity(sql string) (comment, security string) {
	security = "DEFINER"
	m := routineHeader.FindStringSubmatch(sql)
	if m == nil {
		return "", security
	}
	h := m[2]
	upper := strings.ToUpper(h)
	if strings.Contains(strings.Join(strings.Fields(upper), " "), "SQL SECURITY INVOKER") {
		security = "INVOKER"
	}
	i := strings.Index(upper, "COMMENT")
	if i < 0 {
		return "", security
	}
	rest := strings.TrimLeft(h[i+len("COMMENT"):], " \t\r\n")
	if rest == "" || (rest[0] != '\'' && rest[0] != '"') {
		return "", security
	}
	quote := rest[0]
	var b strings.Builder
	for j := 1; j < len(rest); j++ {
		ch := rest[j]
		switch {
		case ch == '\\' && j+1 < len(rest):
			j++
			b.WriteByte(rest[j])
		case ch == quote && j+1 < len(rest) && rest[j+1] == quote:
			j++
			b.WriteByte(quote)
		case ch == quote:
			return b.String(), security
		default:
			b.WriteByte(ch)
		}
	}
	return "", security
}

// utf8mb4DefaultCollation is the collation SHOW CHARACTER SET and SHOW
// COLLATION report as utf8mb4's default: the server's default collation
// (-default-collation; utf8mb4_0900_ai_ci on a MySQL-like server), which
// tables created without COLLATE take. It was always utf8mb4_bin.
func (c *Catalog) utf8mb4DefaultCollation() string {
	if d := c.ServerCollation(); collationCharset(d) == "utf8mb4" {
		return d
	}
	return DefaultCollation
}

// columnSRSID is COLUMNS.SRS_ID: a spatial column's SRID attribute.
func columnSRSID(col *ColumnDef) interface{} {
	if col.SRID == nil {
		return nil
	}
	return int64(*col.SRID)
}

// zerofillWidths are the display widths of unsigned integer types MySQL
// gives a ZEROFILL column declared without one.
var zerofillWidths = map[string]int{"TINYINT": 3, "SMALLINT": 5, "MEDIUMINT": 8, "INT": 10, "INTEGER": 10, "BIGINT": 20}

// ZerofillWidth is the width a ZEROFILL column's values are padded to with
// zeros (an integer's display width, else its type's; a DECIMAL's digits
// and point); false for other columns.
func ZerofillWidth(sqlType string) (int, bool) {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	if !strings.HasSuffix(upper, " ZEROFILL") {
		return 0, false
	}
	base := upper
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	w, ok := zerofillWidths[base]
	if !ok {
		// DECIMAL(p,s) is padded to p digits and its point, FLOAT(M,D)
		// and DOUBLE(M,D) to M characters: 0001.50 for DECIMAL(6,2).
		open := strings.IndexByte(upper, '(')
		end := strings.IndexByte(upper, ')')
		if open < 0 || end < open {
			return 0, false
		}
		parts := strings.Split(upper[open+1:end], ",")
		m, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil || m <= 0 {
			return 0, false
		}
		switch base {
		case "DECIMAL", "NUMERIC", "DEC", "FIXED":
			if len(parts) > 1 && strings.TrimSpace(parts[1]) != "0" {
				m++
			}
			return m, true
		case "FLOAT", "DOUBLE", "REAL":
			if len(parts) == 2 {
				return m, true
			}
		}
		return 0, false
	}
	if open := strings.IndexByte(upper, '('); open >= 0 {
		if end := strings.IndexByte(upper[open:], ')'); end > 0 {
			if n, err := strconv.Atoi(strings.TrimSpace(upper[open+1 : open+end])); err == nil && n > 0 {
				w = n
			}
		}
	}
	return w, true
}

// sessionValue is the session's own value of system variable name, when
// the statement's session holds one.
func sessionValue(session SessionVariableReader, name string) (interface{}, bool) {
	if session == nil {
		return nil, false
	}
	v, ok := session.SessionSystemVariable(name)
	return v, ok && v != nil
}

// ForeignKeyNames are the names of t's foreign keys as SHOW CREATE TABLE
// gives them (t_ibfk_N for unnamed ones).
func ForeignKeyNames(t *TableDef) []string {
	names := make([]string, len(t.ForeignKeys))
	for i, fk := range t.ForeignKeys {
		names[i] = foreignKeyName(t, fk, i)
	}
	return names
}

// routineTypeCharset matches the CHARSET, CHARACTER SET and COLLATE
// clauses of a routine parameter's or RETURNS type.
var routineTypeCharset = regexp.MustCompile(`(?i)\s+(CHARSET|CHARACTER\s+SET|COLLATE)\s+'?([A-Za-z0-9_]+)'?`)

// catalogStartTime stands in for the creation time of objects whose own
// is not known: information_schema's system views (MySQL's is when the
// data dictionary was created), and tables and views stored by versions
// that kept none. TABLES.CREATE_TIME is NOT NULL in MySQL.
var catalogStartTime = time.Now().Unix()

// dictionaryTime is TABLES.CREATE_TIME of an object created at unix
// (seconds; 0 when unknown).
func dictionaryTime(unix int64) string {
	if unix <= 0 {
		unix = catalogStartTime
	}
	return time.Unix(unix, 0).UTC().Format("2006-01-02 15:04:05")
}
