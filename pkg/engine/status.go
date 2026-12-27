package engine

import (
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

// comCounters lists the Com_* variables counted, by statement kind.
var comCounters = []string{
	"Com_select", "Com_insert", "Com_update", "Com_delete", "Com_replace",
	"Com_begin", "Com_commit", "Com_rollback", "Com_savepoint", "Com_set_option",
	"Com_show_create_table", "Com_show_databases", "Com_show_fields", "Com_show_keys",
	"Com_show_status", "Com_show_tables", "Com_show_variables", "Com_create_table",
	"Com_drop_table", "Com_alter_table", "Com_create_index", "Com_drop_index",
	"Com_create_view", "Com_drop_view", "Com_create_trigger", "Com_drop_trigger",
	"Com_change_db", "Com_lock_tables", "Com_analyze", "Com_check",
	"Com_optimize", "Com_explain_other", "Com_assign_to_keycache", "Com_preload_keys",
	"Com_ha_open", "Com_ha_read", "Com_ha_close",
}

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

// countStatement records one statement a client ran.
func (s *serverStatus) countStatement(stmt query.Statement) {
	if s == nil {
		return
	}
	s.questions.Add(1)
	if name := comCounterFor(stmt); name != "" {
		s.com[comCounterIndex[name]].Add(1)
	}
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
		if s.ConflictAction == query.ConflictReplace {
			return "Com_replace"
		}
		return "Com_insert"
	case *query.UpdateStmt:
		return "Com_update"
	case *query.DeleteStmt:
		return "Com_delete"
	case *query.BeginStmt:
		return "Com_begin"
	case *query.CommitStmt:
		return "Com_commit"
	case *query.RollbackStmt:
		return "Com_rollback"
	case *query.SavepointStmt:
		return "Com_savepoint"
	case *query.SetVarStmt:
		return "Com_set_option"
	case *query.ShowCreateTableStmt:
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
		switch s.Kind {
		case "STATUS":
			return "Com_show_status"
		case "VARIABLES":
			return "Com_show_variables"
		}
	case *query.CreateTableStmt:
		return "Com_create_table"
	case *query.DropTableStmt:
		return "Com_drop_table"
	case *query.AlterTableStmt:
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
	case *query.UseStmt:
		return "Com_change_db"
	case *query.LockTablesStmt:
		return "Com_lock_tables"
	case *query.ExplainStmt:
		return "Com_explain_other"
	case *query.HandlerStmt:
		return "Com_ha_" + strings.ToLower(s.Op)
	case *query.TableMaintenanceStmt:
		switch s.Op {
		case "ANALYZE":
			return "Com_analyze"
		case "CHECK":
			return "Com_check"
		case "OPTIMIZE":
			return "Com_optimize"
		case "ASSIGN_TO_KEYCACHE":
			return "Com_assign_to_keycache"
		case "PRELOAD_KEYS":
			return "Com_preload_keys"
		}
	}
	return ""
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

// statusRows is StatusVariables as information_schema rows, by name.
func (db *DB) statusRows() [][2]string {
	vars := db.StatusVariables()
	rows := make([][2]string, 0, len(vars))
	for name, v := range vars {
		rows = append(rows, [2]string{name, strconv.FormatInt(v, 10)})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i][0] < rows[j][0] })
	return rows
}
