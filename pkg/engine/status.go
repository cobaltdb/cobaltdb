package engine

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Server status variables, as SHOW [GLOBAL] STATUS and
// information_schema.GLOBAL_STATUS report them. Monitoring tools
// (mysqld_exporter, mysqladmin status, PMM) read Uptime, Questions, the
// Com_* counters and the connection counters; SHOW STATUS returned no rows.
// The engine counts statements; protocol servers add their connection
// counters with AddStatusSource.

// comCounters lists the Com_* variables: MySQL's, in its order.
var comCounters = func() []string {
	var names []string
	for _, v := range mysqlStatusVariables {
		if strings.HasPrefix(v.name, "Com_") {
			names = append(names, v.name)
		}
	}
	return names
}()

var comCounterIndex = func() map[string]int {
	m := make(map[string]int, len(comCounters))
	for i, n := range comCounters {
		m[n] = i
	}
	return m
}()

type serverStatus struct {
	started   time.Time
	questions atomic.Int64
	slow      atomic.Int64
	com       []atomic.Int64
	// Rows written by INSERT/REPLACE, UPDATE (rows changed) and DELETE:
	// Innodb_rows_inserted/updated/deleted.
	rowsInserted, rowsUpdated, rowsDeleted atomic.Int64

	mu      sync.Mutex
	sources map[int]func() map[string]int64
	nextID  int
}

func newServerStatus() *serverStatus {
	return &serverStatus{started: time.Now(), com: make([]atomic.Int64, len(comCounters))}
}

// countStatement records one statement a client ran (n is 1, or -1 to
// take back a count), in the server's counters and the session's.
func (s *serverStatus) countStatement(sess *Session, stmt query.Statement, n int64) {
	if s == nil {
		return
	}
	name := comCounterFor(stmt)
	s.questions.Add(n)
	if name != "" {
		s.com[comCounterIndex[name]].Add(n)
	}
	if sess != nil {
		st := sess.statementCounters()
		st.questions.Add(n)
		if name != "" {
			st.com[comCounterIndex[name]].Add(n)
		}
	}
}

// sessionStatus is a session's own statement counters: SHOW [SESSION]
// STATUS and SESSION_STATUS report them for Questions and the
// Com_* variables, as MySQL counts them per connection.
type sessionStatus struct {
	questions atomic.Int64
	com       []atomic.Int64
}

func (s *Session) statementCounters() *sessionStatus {
	s.statusOnce.Do(func() {
		s.status = &sessionStatus{com: make([]atomic.Int64, len(comCounters))}
	})
	return s.status
}

// SessionStatus is the session's value of a status variable it counts
// itself (catalog.SessionStatusReader).
func (s *Session) SessionStatus(name string) (int64, bool) {
	st := s.statementCounters()
	switch name {
	case "Questions": // Queries stays the server's, as in MySQL
		return st.questions.Load(), true
	}
	if i, ok := comCounterIndex[name]; ok {
		return st.com[i].Load(), true
	}
	return 0, false
}

// countRows records the rows a successful DML statement wrote, for the
// Innodb_rows_* counters dashboards graph (mysqld_exporter's "InnoDB row
// operations").
func (s *serverStatus) countRows(stmt query.Statement, r Result) {
	if s == nil {
		return
	}
	switch x := stmt.(type) {
	case *query.InsertStmt:
		if r.upsert {
			return // inserted and updated rows are not told apart
		}
		if x.ConflictAction == query.ConflictReplace {
			return // deleted plus inserted rows
		}
		s.rowsInserted.Add(r.RowsAffected)
	case *query.UpdateStmt:
		s.rowsUpdated.Add(r.ChangedRows())
	case *query.DeleteStmt:
		s.rowsDeleted.Add(r.RowsAffected)
	}
}

func comCounterFor(stmt query.Statement) string {
	switch s := stmt.(type) {
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
		return "Com_select"
	case *query.InsertStmt:
		name := "Com_insert"
		if s.ConflictAction == query.ConflictReplace {
			name = "Com_replace"
		}
		if s.Select != nil || s.WithSelect != nil {
			name += "_select"
		}
		return name
	case *query.UpdateStmt:
		if s.From != nil || len(s.Joins) > 0 {
			return "Com_update_multi"
		}
		return "Com_update"
	case *query.DeleteStmt:
		switch {
		case s.Truncate:
			return "Com_truncate"
		case len(s.Using) > 0 || len(s.ExtraTargets) > 0:
			return "Com_delete_multi"
		}
		return "Com_delete"
	case *query.BeginStmt:
		return "Com_begin"
	case *query.CommitStmt:
		return "Com_commit"
	case *query.RollbackStmt:
		if s.ToSavepoint != "" {
			return "Com_rollback_to_savepoint"
		}
		return "Com_rollback"
	case *query.SavepointStmt:
		return "Com_savepoint"
	case *query.ReleaseSavepointStmt:
		return "Com_release_savepoint"
	case *query.SetVarStmt:
		return "Com_set_option"
	case *query.ShowCreateTableStmt:
		switch s.Kind {
		case "PROCEDURE":
			return "Com_show_create_proc"
		case "FUNCTION":
			return "Com_show_create_func"
		case "TRIGGER":
			return "Com_show_create_trigger"
		case "EVENT":
			return "Com_show_create_event"
		case "DATABASE":
			return "Com_show_create_db"
		case "USER":
			return "Com_show_create_user"
		}
		return "Com_show_create_table"
	case *query.ShowDatabasesStmt:
		return "Com_show_databases"
	case *query.ShowColumnsStmt, *query.DescribeStmt:
		return "Com_show_fields"
	case *query.ShowIndexStmt:
		return "Com_show_keys"
	case *query.ShowTablesStmt:
		return "Com_show_tables"
	case *query.ShowInfoStmt:
		return showInfoCounters[s.Kind]
	case *query.CreateTableStmt:
		return "Com_create_table"
	case *query.DropTableStmt:
		return "Com_drop_table"
	case *query.AlterTableStmt:
		if s.RenameStatement {
			return "Com_rename_table"
		}
		return "Com_alter_table"
	case *query.CreateIndexStmt:
		return "Com_create_index"
	case *query.DropIndexStmt:
		return "Com_drop_index"
	case *query.CreateViewStmt:
		return "Com_create_view"
	case *query.DropViewStmt:
		return "Com_drop_view"
	case *query.CreateTriggerStmt:
		return "Com_create_trigger"
	case *query.DropTriggerStmt:
		return "Com_drop_trigger"
	case *query.CreateProcedureStmt:
		if s.IsFunction {
			return "Com_create_function"
		}
		return "Com_create_procedure"
	case *query.DropProcedureStmt:
		if s.IsFunction {
			return "Com_drop_function"
		}
		return "Com_drop_procedure"
	case *query.AlterRoutineStmt:
		if s.IsFunction {
			return "Com_alter_function"
		}
		return "Com_alter_procedure"
	case *query.CallProcedureStmt:
		return "Com_call_procedure"
	case *query.CreateEventStmt:
		return "Com_create_event"
	case *query.AlterEventStmt:
		return "Com_alter_event"
	case *query.DropEventStmt:
		return "Com_drop_event"
	case *query.CreateDatabaseStmt:
		return "Com_create_db"
	case *query.AlterDatabaseStmt:
		return "Com_alter_db"
	case *query.DropDatabaseStmt:
		return "Com_drop_db"
	case *query.UseStmt:
		return "Com_change_db"
	case *query.LockTablesStmt:
		if s.Unlock {
			return "Com_unlock_tables"
		}
		return "Com_lock_tables"
	case *query.FlushStmt:
		return "Com_flush"
	case *query.ExplainStmt:
		return "Com_explain_other"
	case *query.HandlerStmt:
		return "Com_ha_" + strings.ToLower(s.Op)
	case *query.HelpStmt:
		return "Com_help"
	case *query.ServerAdminStmt:
		return serverAdminCounters[s.Action]
	case *query.LoadDataStmt:
		return "Com_load"
	case *query.DoStmt:
		return "Com_do"
	case *query.PrepareStmt:
		return "Com_prepare_sql"
	case *query.ExecutePreparedStmt:
		return "Com_execute_sql"
	case *query.DeallocatePrepareStmt:
		return "Com_dealloc_sql"
	case *query.GetDiagnosticsStmt:
		return "Com_get_diagnostics"
	case *query.SignalStmt:
		if s.Resignal {
			return "Com_resignal"
		}
		return "Com_signal"
	case *query.XAStmt:
		return "Com_xa_" + strings.ToLower(s.Action)
	case *query.TableMaintenanceStmt:
		switch s.Op {
		case "ANALYZE":
			return "Com_analyze"
		case "CHECK":
			return "Com_check"
		case "CHECKSUM":
			return "Com_checksum"
		case "OPTIMIZE":
			return "Com_optimize"
		case "REPAIR":
			return "Com_repair"
		case "ASSIGN_TO_KEYCACHE":
			return "Com_assign_to_keycache"
		case "PRELOAD_KEYS":
			return "Com_preload_keys"
		}
	}
	return ""
}

// serverAdminCounters are the Com_* counters of server administration
// statements, by action.
var serverAdminCounters = map[string]string{
	"RESET PERSIST": "Com_reset", "RESET BINARY LOGS": "Com_reset", "PURGE BINARY LOGS": "Com_purge",
	"ALTER INSTANCE": "Com_alter_instance", "INSTALL PLUGIN": "Com_install_plugin",
	"UNINSTALL PLUGIN": "Com_uninstall_plugin", "INSTALL COMPONENT": "Com_install_component",
	"UNINSTALL COMPONENT": "Com_uninstall_component", "CLONE": "Com_clone",
}

// showInfoCounters are the Com_show_* counters of SHOW statements run
// over information_schema, by kind.
var showInfoCounters = map[string]string{
	"STATUS": "Com_show_status", "VARIABLES": "Com_show_variables", "WARNINGS": "Com_show_warnings",
	"ERRORS": "Com_show_errors", "COUNT WARNINGS": "Com_show_warnings", "COUNT ERRORS": "Com_show_errors",
	"TABLE STATUS": "Com_show_table_status", "ENGINES": "Com_show_storage_engines",
	"COLLATION": "Com_show_collations", "CHARACTER SET": "Com_show_charsets", "TRIGGERS": "Com_show_triggers",
	"EVENTS": "Com_show_events", "PLUGINS": "Com_show_plugins", "PRIVILEGES": "Com_show_privileges",
	"GRANTS": "Com_show_grants", "PROCEDURE STATUS": "Com_show_procedure_status",
	"FUNCTION STATUS": "Com_show_function_status", "PROCESSLIST": "Com_show_processlist",
	"OPEN TABLES": "Com_show_open_tables", "PROFILES": "Com_show_profiles", "PROFILE": "Com_show_profile",
	"ENGINE STATUS": "Com_show_engine_status", "ENGINE MUTEX": "Com_show_engine_mutex",
}

// longQueryTime is MySQL's default long_query_time: Slow_queries counts
// statements that took at least this long.
const longQueryTime = 10 * time.Second

// observe records a statement's duration.
func (s *serverStatus) observe(d time.Duration) {
	if s != nil && d >= longQueryTime {
		s.slow.Add(1)
	}
}

// AddStatusSource adds status variables computed by fn (a protocol
// server's connection counters) to SHOW STATUS; values of the same name
// from several sources are added up. The returned function removes it.
func (db *DB) AddStatusSource(fn func() map[string]int64) (remove func()) {
	s := db.status
	if s == nil { // a DB not made by Open
		return func() {}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sources == nil {
		s.sources = make(map[int]func() map[string]int64)
	}
	id := s.nextID
	s.nextID++
	s.sources[id] = fn
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.sources, id)
	}
}

// StatusVariables returns the server status variables by name.
func (db *DB) StatusVariables() map[string]int64 {
	s := db.status
	if s == nil || db.catalog == nil { // a DB not made by Open
		return map[string]int64{}
	}
	vars := map[string]int64{
		"Uptime":                    int64(time.Since(s.started).Seconds()),
		"Uptime_since_flush_status": int64(time.Since(s.started).Seconds()),
		"Questions":                 s.questions.Load(),
		"Queries":                   s.questions.Load(),
		"Slow_queries":              s.slow.Load(),
		"Threads_connected":         0,
		"Threads_running":           0,
		"Connections":               0,
		"Aborted_connects":          0,
		"Aborted_clients":           0,
		"Max_used_connections":      0,
		"Open_tables":               int64(len(db.catalog.ListTables())),
		"Opened_tables":             int64(len(db.catalog.ListTables())),
	}
	vars["Select_scan"], vars["Select_full_join"] = db.catalog.ScanCounts()
	vars["Select_covering_index"] = db.catalog.CoveringIndexScans()
	vars["Select_fulltext_prune"] = db.catalog.FTSIndexPrunes()
	vars["Select_partition_prunes"] = db.catalog.PartitionPrunes()
	vars["Innodb_rows_inserted"] = s.rowsInserted.Load()
	vars["Innodb_rows_updated"] = s.rowsUpdated.Load()
	vars["Innodb_rows_deleted"] = s.rowsDeleted.Load()
	for name, v := range db.catalog.RowLockStats() {
		vars[name] = v
	}
	for i, name := range comCounters {
		vars[name] = s.com[i].Load()
	}
	s.mu.Lock()
	sources := make([]func() map[string]int64, 0, len(s.sources))
	for _, fn := range s.sources {
		sources = append(sources, fn)
	}
	s.mu.Unlock()
	for _, fn := range sources {
		for name, v := range fn() {
			vars[name] += v
		}
	}
	return vars
}

// statusRows is the status variables as information_schema rows: MySQL's
// in its order (global ones only for GLOBAL_STATUS), those the engine
// computes with their values, then the engine's own by name.
func (db *DB) statusRows(global bool) [][2]string {
	vars := db.StatusVariables()
	rows := make([][2]string, 0, len(mysqlStatusVariables)+8)
	known := make(map[string]bool, len(mysqlStatusVariables))
	for _, v := range mysqlStatusVariables {
		known[v.name] = true
		if global && v.session {
			continue
		}
		value := v.value
		if n, ok := vars[v.name]; ok {
			value = strconv.FormatInt(n, 10)
		} else if v.name == "Innodb_buffer_pool_load_status" && db.status != nil {
			t := db.status.started
			value = fmt.Sprintf("Buffer pool(s) load completed at %s %2d:%s", t.Format("060102"), t.Hour(), t.Format("04:05"))
		}
		rows = append(rows, [2]string{v.name, value})
	}
	var extra [][2]string
	for name, v := range vars {
		if !known[name] {
			extra = append(extra, [2]string{name, strconv.FormatInt(v, 10)})
		}
	}
	sort.Slice(extra, func(i, j int) bool { return extra[i][0] < extra[j][0] })
	return append(rows, extra...)
}
