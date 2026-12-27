package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ErrDatabaseNotFound is returned by DROP DATABASE for a name no client
// has used for the database (MySQL error 1008).
var ErrDatabaseNotFound = fmt.Errorf("database doesn't exist")

// NoteDatabaseName records a name a client used for the database: one it
// connected with, selected with USE or created with CREATE DATABASE.
func (db *DB) NoteDatabaseName(name string) {
	if _, known := db.databaseNames.LoadOrStore(strings.ToLower(name), struct{}{}); !known && db.catalog != nil {
		// Kept in the catalog, so DROP DATABASE knows the name after a
		// restart (catalog_schema_names.go).
		_ = db.catalog.NoteSchemaName(name)
	}
}

// KnowsDatabaseName reports whether name is a name of this database: the
// default name or one a client used (NoteDatabaseName).
func (db *DB) KnowsDatabaseName(name string) bool {
	if strings.EqualFold(name, catalog.DefaultSchemaName) {
		return true
	}
	_, known := db.databaseNames.Load(strings.ToLower(name))
	return known
}

// KnownDatabaseNames lists this database's names: the default name and
// those clients used.
func (db *DB) KnownDatabaseNames() []string {
	names := []string{catalog.DefaultSchemaName}
	db.databaseNames.Range(func(k, _ interface{}) bool {
		if name, ok := k.(string); ok && !strings.EqualFold(name, catalog.DefaultSchemaName) {
			names = append(names, name)
		}
		return true
	})
	sort.Strings(names[1:])
	return names
}

// SetDatabaseNamesSource adds the names names returns to SHOW DATABASES
// and information_schema.SCHEMATA (the other databases of a server in
// multi-database mode).
func (db *DB) SetDatabaseNamesSource(names func() []string) {
	db.catalog.SetExtraDatabaseNames(names)
}

// SetAccountLister sets the source of the accounts mysql.user lists
// (user names; every account is reported with host '%').
func (db *DB) SetAccountLister(fn func() []string) {
	db.catalog.SetAccountLister(fn)
}

// AccountLister returns the source SetAccountLister set, or nil.
func (db *DB) AccountLister() func() []string {
	return db.catalog.AccountLister()
}

// SetPrivilegeLister sets the source of information_schema's privilege
// tables (USER_PRIVILEGES and friends).
func (db *DB) SetPrivilegeLister(fn func() []catalog.PrivilegeGrant) {
	db.catalog.SetPrivilegeLister(fn)
}

// PrivilegeLister returns the source SetPrivilegeLister set, or nil.
func (db *DB) PrivilegeLister() func() []catalog.PrivilegeGrant {
	return db.catalog.PrivilegeLister()
}

// loadDatabaseNames restores the names clients used before a restart.
func (db *DB) loadDatabaseNames() {
	for _, name := range db.catalog.SchemaNames() {
		db.databaseNames.Store(name, struct{}{})
	}
}

// dropDatabase runs DROP DATABASE. The engine holds one database, which
// sessions know by the name they selected (catalog.DefaultSchemaName
// without one). Only such names exist - the session's, the default and
// those clients used (NoteDatabaseName) - so dropping another one is an
// error (a no-op with IF EXISTS) rather than a way to empty the database
// by accident.
// Dropping it drops every trigger, procedure, view and table, each as its
// own DROP statement with foreign key checks off, the way MySQL removes a
// schema's objects. The database itself stays usable, as after MySQL's
// DROP DATABASE and CREATE DATABASE (ORMs' EnsureDeleted/EnsureCreated).
func (db *DB) dropDatabase(ctx context.Context, stmt *query.DropDatabaseStmt) (Result, error) {
	current := catalog.DefaultSchemaName
	if sess := sessionFrom(ctx); sess != nil && sess.Database() != "" {
		current = sess.Database()
	}
	_, used := db.databaseNames.Load(strings.ToLower(stmt.Name))
	if !used && !strings.EqualFold(stmt.Name, current) && !strings.EqualFold(stmt.Name, catalog.DefaultSchemaName) {
		if stmt.IfExists {
			catalog.NoteNote(codedError(1008, "Can't drop database '%s'; database doesn't exist", stmt.Name))
			return Result{}, nil
		}
		return Result{}, fmt.Errorf("can't drop database '%s'; %w", stmt.Name, ErrDatabaseNotFound)
	}
	defer db.catalog.DisableForeignKeyChecks()()

	var drops []string
	add := func(kind string, names []string) {
		sort.Strings(names)
		for _, n := range names {
			drops = append(drops, "DROP "+kind+" IF EXISTS `"+strings.ReplaceAll(n, "`", "``")+"`")
		}
	}
	var events []string
	for _, ev := range db.catalog.Events() {
		events = append(events, ev.Name)
	}
	add("EVENT", events) // MySQL drops a schema's events too
	add("TRIGGER", mapKeys(db.catalog.ListTriggerSQL()))
	add("PROCEDURE", mapKeys(db.catalog.ListProcedureSQL()))
	views := len(db.catalog.ListViewSQL())
	add("VIEW", mapKeys(db.catalog.ListViewSQL()))
	add("MATERIALIZED VIEW", db.catalog.ListMaterializedViews())
	mvs := make(map[string]bool)
	for _, n := range db.catalog.ListMaterializedViews() {
		mvs[strings.ToLower(n)] = true
	}
	var tables []string
	for _, n := range db.catalog.ListTables() {
		if !mvs[strings.ToLower(n)] {
			tables = append(tables, n)
		}
	}
	add("TABLE", tables)

	for _, sql := range drops {
		drop, err := query.Parse(sql)
		if err != nil {
			return Result{}, fmt.Errorf("drop database: %w", err)
		}
		if _, err := db.execute(ctx, sql, drop, nil); err != nil {
			return Result{}, fmt.Errorf("drop database: %w", err)
		}
	}
	if !strings.EqualFold(stmt.Name, current) && !strings.EqualFold(stmt.Name, catalog.DefaultSchemaName) {
		// The name no longer names the database: SHOW DATABASES leaves it
		// out and DROP DATABASE IF EXISTS of it notes 1008, as in MySQL.
		db.databaseNames.Delete(strings.ToLower(stmt.Name))
		if err := db.catalog.ForgetSchemaName(stmt.Name); err != nil {
			return Result{}, err
		}
		if err := db.persistSchema(); err != nil {
			return Result{}, err
		}
	}
	// MySQL counts the tables and views it dropped.
	return Result{RowsAffected: int64(len(tables) + views)}, nil
}

func mapKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
