package query

import "strings"

// TableAccess is one (table, permission action) pair a statement needs.
type TableAccess struct {
	Table, Action string
}

// RequiredTableAccess lists the per-table permissions a statement needs.
// Protocol authorization used to look only at the first keyword and check a
// global grant, so a table-scoped grant never worked and a global grant
// reached every table (S5). Statements that change security or server state — RLS
// policies, foreign tables (they read server files), procedures, triggers,
// materialized views, maintenance — are admin-only. tableless reports a read
// that touches no table; no checks with neither flag means "fall back to
// the global check" (SHOW TABLES and other metadata statements).
func RequiredTableAccess(stmt Statement) (checks []TableAccess, adminOnly, tableless bool) {
	add := func(table, action string) {
		// information_schema is readable like a table-less SELECT (it lists
		// every table's metadata, not its rows).
		if table != "" && !strings.HasPrefix(strings.ToLower(table), "information_schema.") {
			checks = append(checks, TableAccess{Table: table, Action: action})
		}
	}
	reads := func(s Statement) {
		for _, t := range TablesReadBy(s) {
			add(t, "SELECT")
		}
	}
	switch s := stmt.(type) {
	case *SelectStmt, *UnionStmt, *SelectStmtWithCTE:
		reads(s)
		if sel, ok := s.(*SelectStmt); ok && sel.Outfile != nil {
			// INTO OUTFILE writes a server file: MySQL's FILE privilege,
			// which only administrators hold here.
			return checks, true, false
		}
		return checks, false, len(checks) == 0
	case *ExplainStmt:
		// EXPLAIN reads the plan of its statement: require read access to
		// every table that statement touches, whatever its kind.
		inner, innerAdmin, innerTableless := RequiredTableAccess(s.Statement)
		for _, chk := range inner {
			add(chk.Table, "SELECT")
		}
		return checks, innerAdmin, innerTableless
	case *InsertStmt:
		add(s.Table, "INSERT")
		if s.ConflictAction == ConflictReplace || (s.OnConflict != nil && s.OnConflict.DoUpdate != nil) {
			// REPLACE deletes conflicting rows; ON CONFLICT DO UPDATE rewrites them.
			if s.ConflictAction == ConflictReplace {
				add(s.Table, "DELETE")
			} else {
				add(s.Table, "UPDATE")
			}
		}
		reads(s)
	case *UpdateStmt:
		add(s.Table, "UPDATE")
		reads(s)
	case *DeleteStmt:
		if s.KeepFrom {
			add(s.Table, "SELECT") // joined, not deleted from
		} else {
			add(s.Table, "DELETE")
		}
		// Every other target of a multi-table DELETE (a name or an alias
		// of a joined table) is deleted from too; it used to be checked
		// for reading only.
		for _, target := range s.ExtraTargets {
			for _, ref := range s.Using {
				if ref != nil && (strings.EqualFold(ref.Alias, target) || (ref.Alias == "" && strings.EqualFold(ref.Name, target))) {
					add(ref.Name, "DELETE")
				}
			}
		}
		reads(s)
	case *CreateTableStmt:
		add(s.Table, "CREATE")
		reads(s)
	case *CreateIndexStmt:
		add(s.Table, "CREATE")
	case *CreateViewStmt:
		add(s.Name, "CREATE")
		reads(s)
	case *DropTableStmt:
		add(s.Table, "DROP")
		for _, t := range s.More {
			add(t, "DROP")
		}
	case *DropViewStmt:
		add(s.Name, "DROP")
		for _, v := range s.More {
			add(v, "DROP")
		}
	case *AlterTableStmt:
		add(s.Table, "ALTER")
		for _, more := range s.More {
			add(more.Table, "ALTER")
		}
		if s.ExchangeTable != "" {
			// MySQL wants ALTER, INSERT, CREATE and DROP on both tables.
			for _, t := range []string{s.Table, s.ExchangeTable} {
				add(t, "ALTER")
				add(t, "INSERT")
				add(t, "DROP")
			}
		}
	case *LoadDataStmt:
		add(s.Table, "INSERT")
		if s.Replace {
			add(s.Table, "DELETE")
		}
		if !s.Local {
			// Server-side file read requires MySQL's FILE privilege, which
			// only administrators hold here (mirrors SELECT ... INTO OUTFILE).
			return checks, true, false
		}
	case *DescribeStmt:
		add(s.Table, "SELECT")
	case *ShowColumnsStmt:
		add(s.Table, "SELECT")
	case *ShowCreateTableStmt:
		switch s.Kind {
		case "", "VIEW":
			add(s.Table, "SELECT")
		case "DATABASE":
			return nil, false, true
		default: // TRIGGER, PROCEDURE: admin only
			return nil, true, false
		}
	case *ShowIndexStmt:
		add(s.Table, "SELECT")
	case *DoStmt:
		return RequiredTableAccess(&SelectStmt{Columns: s.Exprs})
	case *GetDiagnosticsStmt, *SignalStmt:
		return nil, false, true // reads the session's diagnostics
	case *XAStmt:
		// Transaction control, like BEGIN and COMMIT: the statements of the
		// branch are checked themselves.
		return nil, false, true
	case *PrepareStmt:
		// PREPARE validates table/column names immediately (prepareCheck);
		// authorize literal SQL against its target tables so non-admins
		// cannot probe unauthorized table/column existence, and require
		// admin for dynamic @variable SQL (matching EXECUTE).
		if s.FromVariable != "" {
			return nil, true, false
		}
		if s.SQL != "" {
			inner, err := Parse(s.SQL)
			if err != nil {
				return nil, true, false
			}
			return RequiredTableAccess(inner)
		}
		return nil, false, true
	case *DeallocatePrepareStmt:
		return nil, false, true
	case *HelpStmt:
		return nil, false, true
	case *HandlerStmt:
		// HANDLER OPEN needs SELECT on the table; READ and CLOSE name the
		// session's handler, checked when it was opened.
		if s.Op != "OPEN" {
			return nil, false, true
		}
		add(s.Table, "SELECT")
	case *TableMaintenanceStmt:
		// MySQL: CHECK and CHECKSUM need SELECT; ANALYZE, OPTIMIZE and
		// REPAIR need SELECT and INSERT.
		for _, t := range s.Tables {
			add(t, "SELECT")
			if s.Op != "CHECK" && s.Op != "CHECKSUM" && s.Op != "ASSIGN_TO_KEYCACHE" && s.Op != "PRELOAD_KEYS" {
				add(t, "INSERT")
			}
		}
	case *LockTablesStmt:
		// MySQL: LOCK TABLES needs SELECT on each table; FLUSH TABLES WITH
		// READ LOCK (RELOAD) holds back every write and is admin-only.
		if s.Global {
			return nil, true, false
		}
		for _, t := range s.Tables {
			add(t.Name, "SELECT")
		}
		return checks, false, len(checks) == 0
	case *FlushStmt:
		return nil, true, false
	case *ShowTablesStmt, *ShowDatabasesStmt, *ShowInfoStmt:
		// Metadata reads served from information_schema, which servers
		// filter to the tables the user holds a privilege on; like
		// SELECT 1, any user who may read some table may run them.
		return nil, false, true
	case *DropIndexStmt:
		// No single table to scope to: global grant (fallback).
	case *CreateDatabaseStmt, *AlterDatabaseStmt, *DropDatabaseStmt:
		// MySQL: the global CREATE, ALTER or DROP privilege (the
		// fallback's action is the first keyword). Rails' db:create runs
		// CREATE DATABASE as the application's user.
	default:
		return nil, true, false
	}
	return checks, false, false
}
