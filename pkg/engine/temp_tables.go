package engine

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Temporary tables belong to the session that creates them, as in MySQL:
// CREATE TEMPORARY TABLE t in a session creates a catalog table under an
// internal name (tempTableInternalName) and the session's statements
// read "t" as that table, so it shadows a permanent table t, two sessions
// may each have their own t, and other sessions never see it. The session's
// temporary tables are dropped when it ends or is reset
// (DB.ReleaseSessionLocks). They used to be ordinary catalog tables shared
// by every connection and kept until restart, so a second connection's
// CREATE TEMPORARY TABLE t failed, CREATE TEMPORARY TABLE t over a
// permanent t failed, and DROP TEMPORARY TABLE t dropped the permanent
// table t. DROP TEMPORARY TABLE now drops temporary tables only.

var sessionSeq atomic.Uint64

// tempTableInternalName is the catalog name of a session's temporary
// table.
func tempTableInternalName(sessionID uint64, name string) string {
	return "__tmp" + strconv.FormatUint(sessionID, 10) + "__" + strings.ToLower(name)
}

// IsTemporaryTableName reports whether a catalog table name is a
// session's temporary table (listed by no SHOW TABLES or
// information_schema).
func IsTemporaryTableName(name string) bool {
	if !strings.HasPrefix(name, "__tmp") {
		return false
	}
	rest := name[len("__tmp"):]
	i := strings.Index(rest, "__")
	if i <= 0 {
		return false
	}
	_, err := strconv.ParseUint(rest[:i], 10, 64)
	return err == nil
}

// temporaryTableUserName is the name a session gave a temporary table,
// from its catalog name.
func temporaryTableUserName(internal string) (string, bool) {
	if !IsTemporaryTableName(internal) {
		return "", false
	}
	rest := internal[len("__tmp"):]
	return rest[strings.Index(rest, "__")+2:], true
}

// registerTempTable records name as one of the session's temporary
// tables and returns its catalog name.
func (s *Session) registerTempTable(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.id == 0 {
		s.id = sessionSeq.Add(1)
	}
	if s.tempTables == nil {
		s.tempTables = make(map[string]string)
	}
	internal := tempTableInternalName(s.id, name)
	s.tempTables[strings.ToLower(name)] = internal
	return internal
}

// tempTableNames returns the session's temporary table names (lower case)
// with their catalog names.
func (s *Session) tempTableNames() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.tempTables) == 0 {
		return nil
	}
	out := make(map[string]string, len(s.tempTables))
	for k, v := range s.tempTables {
		out[k] = v
	}
	return out
}

// takeTempTables empties the session's list of temporary tables and
// returns their catalog names.
func (s *Session) takeTempTables() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.tempTables))
	for _, v := range s.tempTables {
		out = append(out, v)
	}
	s.tempTables = nil
	return out
}

// dropSessionTempTables drops the temporary tables of a session that ends
// or is reset.
func (db *DB) dropSessionTempTables(s *Session) {
	for _, internal := range s.takeTempTables() {
		if _, err := db.catalog.GetTable(internal); err != nil {
			continue
		}
		_, _ = db.execute(context.Background(), "", &query.DropTableStmt{Table: internal, IfExists: true}, nil)
	}
}

// liveTempTables maps the session's temporary table names to the catalog
// names of those that exist.
func (db *DB) liveTempTables(s *Session) map[string]string {
	names := s.tempTableNames()
	for name, internal := range names {
		if t, err := db.catalog.GetTable(internal); err != nil || t == nil {
			delete(names, name)
		}
	}
	return names
}

// bindTemporaryTables returns stmt with the session's temporary tables
// named by their catalog names (a copy when anything changes; stmt may be
// a cached AST shared by sessions).
func (db *DB) bindTemporaryTables(ctx context.Context, stmt query.Statement) (query.Statement, error) {
	sess := sessionFrom(ctx)
	if sess == nil {
		return stmt, nil
	}
	if ct, ok := stmt.(*query.CreateTableStmt); ok && ct.Temporary {
		live := db.liveTempTables(sess)
		cp := query.CloneStatement(ct).(*query.CreateTableStmt)
		if len(live) > 0 {
			renameTempTables(cp, live)
		}
		cp.Table = sess.registerTempTable(ct.Table)
		return cp, nil
	}
	drop, isDrop := stmt.(*query.DropTableStmt)
	if isDrop && drop.Temporary {
		return db.bindDropTemporary(sess, drop)
	}
	live := db.liveTempTables(sess)
	if len(live) == 0 || !mentionsAny(stmt, live) {
		return stmt, nil
	}
	if cv, ok := stmt.(*query.CreateViewStmt); ok && cv.Query != nil {
		// A view outlives the session: MySQL refuses one over a temporary
		// table (1352). It was stored over the table's internal name and
		// failed once the session ended.
		var temp string
		ctes := map[string]bool{}
		collectCTENames(reflect.ValueOf(cv.Query), ctes)
		visitTableNames(reflect.ValueOf(cv.Query), func(name *string, _ *string) {
			if _, ok := live[strings.ToLower(*name)]; ok && temp == "" && !ctes[strings.ToLower(*name)] {
				temp = *name
			}
		})
		if temp != "" {
			return nil, fmt.Errorf("View's SELECT refers to a temporary table '%s'", temp) //nolint:staticcheck // MySQL's message (1352)
		}
	}
	cp := query.CloneStatement(stmt)
	renameTempTables(cp, live)
	return cp, nil
}

// bindDropTemporary binds DROP TEMPORARY TABLE: every name must be one of
// the session's temporary tables (MySQL's 1051 otherwise, unless IF
// EXISTS, which skips it).
func (db *DB) bindDropTemporary(sess *Session, drop *query.DropTableStmt) (query.Statement, error) {
	if mt, ok := db.catalog.ManagerTransaction().(*txn.Transaction); (ok && mt != nil && mt.ReadOnly) || (!db.catalog.IsTransactionActive() && sess.readOnlyNow()) {
		// Read-only mode refuses the DDL before it looks the names up.
		return nil, fmt.Errorf("%w: %T", txn.ErrReadOnlyTxn, drop)
	}
	live := db.liveTempTables(sess)
	var tables []string
	for _, name := range append([]string{drop.Table}, drop.More...) {
		internal, ok := live[strings.ToLower(name)]
		if !ok {
			if drop.IfExists {
				continue
			}
			return nil, fmt.Errorf("Unknown table '%s'", name) //nolint:staticcheck // MySQL's message (1051)
		}
		tables = append(tables, internal)
	}
	if len(tables) == 0 {
		return &query.DropTableStmt{Temporary: true}, nil // nothing to drop
	}
	return &query.DropTableStmt{Table: tables[0], More: tables[1:], IfExists: drop.IfExists, Temporary: true}, nil
}

// mentionsAny reports whether any table name in stmt is a key of names.
func mentionsAny(stmt query.Statement, names map[string]string) bool {
	found := false
	visitTableNames(reflect.ValueOf(stmt), func(name *string, _ *string) {
		if _, ok := names[strings.ToLower(*name)]; ok {
			found = true
		}
	})
	return found
}

// renameTempTables replaces the names of the session's temporary tables
// in stmt by their catalog names; a renamed table reference without alias
// gets its old name as alias, so qualified columns (t.x) still resolve.
// CTEs of the statement shadow temporary tables, as they shadow tables.
func renameTempTables(stmt query.Statement, names map[string]string) {
	ctes := map[string]bool{}
	collectCTENames(reflect.ValueOf(stmt), ctes)
	visitTableNames(reflect.ValueOf(stmt), func(name *string, alias *string) {
		lower := strings.ToLower(*name)
		internal, ok := names[lower]
		if !ok || ctes[lower] {
			return
		}
		if alias != nil && *alias == "" {
			*alias = *name
		}
		*name = internal
	})
}

var queryPkgPath = reflect.TypeOf(query.SelectStmt{}).PkgPath()

func collectCTENames(v reflect.Value, out map[string]bool) {
	walkQueryAST(v, func(p reflect.Value) {
		if def, ok := p.Interface().(*query.CTEDef); ok && def != nil {
			out[strings.ToLower(def.Name)] = true
		}
	})
}

// visitTableNames calls f with every table name of stmt: table references
// (FROM, JOIN, USING; with their alias) and the target or subject table of
// DML, DDL and SHOW statements.
func visitTableNames(v reflect.Value, f func(name *string, alias *string)) {
	walkQueryAST(v, func(p reflect.Value) {
		switch s := p.Interface().(type) {
		case *query.TableRef:
			if s != nil && s.Name != "" && s.Subquery == nil && s.SubqueryStmt == nil && s.JoinGroup == nil && s.JSONTable == nil {
				f(&s.Name, &s.Alias)
			}
		case *query.InsertStmt:
			f(&s.Table, nil)
		case *query.UpdateStmt:
			f(&s.Table, &s.Alias)
		case *query.DeleteStmt:
			if s.Table != "" {
				f(&s.Table, &s.Alias)
			}
		case *query.CreateTableStmt:
			if s.LikeTable != "" {
				f(&s.LikeTable, nil)
			}
		case *query.CreateIndexStmt:
			f(&s.Table, nil)
		case *query.DropIndexStmt:
			if s.Table != "" {
				f(&s.Table, nil) // DROP INDEX k ON tmp
			}
		case *query.AlterTableStmt:
			f(&s.Table, nil)
			if s.ExchangeTable != "" {
				f(&s.ExchangeTable, nil)
			}
		case *query.DropTableStmt:
			f(&s.Table, nil)
			for i := range s.More {
				f(&s.More[i], nil)
			}
		case *query.DescribeStmt:
			f(&s.Table, nil)
		case *query.ShowColumnsStmt:
			f(&s.Table, nil)
		case *query.ShowIndexStmt:
			f(&s.Table, nil)
		case *query.ShowCreateTableStmt:
			if s.Kind == "" {
				f(&s.Table, nil)
			}
		case *query.TableMaintenanceStmt:
			for i := range s.Tables {
				f(&s.Tables[i], nil)
			}
		}
	})
}

// walkQueryAST calls f with every non-nil pointer to a struct of package
// query reachable from v (the AST only: values of other packages, such as
// a session's variable store, are not entered).
func walkQueryAST(v reflect.Value, f func(p reflect.Value)) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			walkQueryAST(v.Elem(), f)
		}
	case reflect.Pointer:
		if v.IsNil() || v.Elem().Kind() != reflect.Struct || v.Elem().Type().PkgPath() != queryPkgPath {
			return
		}
		f(v)
		walkQueryAST(v.Elem(), f)
	case reflect.Struct:
		if v.Type().PkgPath() != queryPkgPath {
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				walkQueryAST(v.Field(i), f)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			walkQueryAST(v.Index(i), f)
		}
	}
}
