package protocol

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Multi-database mode. Without it the server has one engine database that
// every database name a client uses refers to: two applications sharing
// a server saw each other's tables, and DROP DATABASE of one dropped the
// other's objects. With it (MySQLServer.SetDatabases, the server's
// -multi-database flag) each database is its own engine instance in its
// own directory; the names the default database already knows (its
// default name and the names clients used before) stay with it, so
// existing data keeps its name. A session reads and writes the database
// it selected (handshake, USE, COM_INIT_DB). A qualifier naming another
// database (otherdb.t) is not followed: each instance has its own tables.

// databaseNamePattern limits names to ones that are safe as directory
// names.
var databaseNamePattern = regexp.MustCompile(`^[A-Za-z0-9_$]{1,64}$`)

// systemDatabaseNames are MySQL's own schemas, which cannot be created.
var systemDatabaseNames = map[string]bool{"information_schema": true, "mysql": true, "performance_schema": true, "sys": true}

// Databases is the set of databases of a server in multi-database mode.
type Databases struct {
	mu   sync.Mutex
	def  *engine.DB
	dir  string
	open func(path string) (*engine.DB, error)
	dbs  map[string]*engine.DB // opened databases by lower-case name
}

// NewDatabases returns the database set whose default database is def and
// whose other databases live in dir/<name>/, opened with open(path).
func NewDatabases(def *engine.DB, dir string, open func(path string) (*engine.DB, error)) (*Databases, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	d := &Databases{def: def, dir: dir, open: open, dbs: map[string]*engine.DB{}}
	def.SetDatabaseNamesSource(d.Names)
	return d, nil
}

// databaseFile is the engine data file of a database directory.
const databaseFile = "data.cdb"

func (d *Databases) path(lower string) string {
	return filepath.Join(d.dir, lower, databaseFile)
}

func (d *Databases) existsLocked(lower string) bool {
	if _, ok := d.dbs[lower]; ok {
		return true
	}
	_, err := os.Stat(d.path(lower))
	return err == nil
}

// Lookup returns the database name selects: the default one for the
// names it knows, else the named database, opened on first use. ok is
// false for a database that does not exist.
func (d *Databases) Lookup(name string) (db *engine.DB, ok bool, err error) {
	if name == "" || d.def.KnowsDatabaseName(name) {
		return d.def, true, nil
	}
	lower := strings.ToLower(name)
	if !databaseNamePattern.MatchString(name) {
		return nil, false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if db, ok := d.dbs[lower]; ok {
		return db, true, nil
	}
	if !d.existsLocked(lower) {
		return nil, false, nil
	}
	db, err = d.openLocked(lower)
	if err != nil {
		return nil, false, err
	}
	return db, true, nil
}

func (d *Databases) openLocked(lower string) (*engine.DB, error) {
	db, err := d.open(d.path(lower))
	if err != nil {
		return nil, fmt.Errorf("open database %s: %w", lower, err)
	}
	db.SetDatabaseNamesSource(d.Names)
	// Accounts are server-wide: every database lists the default one's.
	db.SetAccountLister(func() []string {
		if f := d.def.AccountLister(); f != nil {
			return f()
		}
		return nil
	})
	db.SetPrivilegeLister(func() []catalog.PrivilegeGrant {
		if f := d.def.PrivilegeLister(); f != nil {
			return f()
		}
		return nil
	})
	db.NoteDatabaseName(lower)
	d.dbs[lower] = db
	return db, nil
}

// errDatabaseExists is MySQL's 1007.
var errDatabaseExists = errors.New("database exists")

// Create creates a database; it fails with errDatabaseExists when the name
// is taken.
func (d *Databases) Create(name string) error {
	lower := strings.ToLower(name)
	if d.def.KnowsDatabaseName(name) || systemDatabaseNames[lower] {
		return errDatabaseExists
	}
	if !databaseNamePattern.MatchString(name) {
		return fmt.Errorf("incorrect database name '%s'", name)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.existsLocked(lower) {
		return errDatabaseExists
	}
	dbDir := filepath.Join(d.dir, lower)
	if err := os.MkdirAll(dbDir, 0o750); err != nil {
		return err
	}
	if _, err := d.openLocked(lower); err != nil {
		_ = os.RemoveAll(dbDir)
		return err
	}
	return nil
}

// Drop closes a separate database and deletes its files. handled is false
// for the default database's names, which the engine drops (its objects).
func (d *Databases) Drop(name string) (handled, existed bool, err error) {
	if d.def.KnowsDatabaseName(name) {
		return false, true, nil
	}
	lower := strings.ToLower(name)
	if !databaseNamePattern.MatchString(name) {
		return true, false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.existsLocked(lower) {
		return true, false, nil
	}
	if db, ok := d.dbs[lower]; ok {
		if err := db.Close(); err != nil {
			return true, true, err
		}
		delete(d.dbs, lower)
	}
	return true, true, os.RemoveAll(filepath.Join(d.dir, lower))
}

// Names lists every database: the default one's names and the separate
// databases.
func (d *Databases) Names() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	seen := map[string]bool{}
	var names []string
	for _, name := range d.def.KnownDatabaseNames() {
		if !seen[strings.ToLower(name)] {
			seen[strings.ToLower(name)] = true
			names = append(names, name)
		}
	}
	for name := range d.dbs {
		seen[name] = true
		names = append(names, name)
	}
	if entries, err := os.ReadDir(d.dir); err == nil {
		for _, e := range entries {
			if e.IsDir() && !seen[e.Name()] && databaseNamePattern.MatchString(e.Name()) {
				if _, err := os.Stat(d.path(e.Name())); err == nil {
					names = append(names, e.Name())
				}
			}
		}
	}
	sort.Strings(names)
	return names
}

// Close closes every opened separate database (not the default one).
func (d *Databases) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	var errs []error
	for name, db := range d.dbs {
		if err := db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close database %s: %w", name, err))
		}
		delete(d.dbs, name)
	}
	return errors.Join(errs...)
}

// SetDatabases turns on multi-database mode.
func (s *MySQLServer) SetDatabases(d *Databases) {
	s.mu.Lock()
	s.databases = d
	s.mu.Unlock()
}

func (s *MySQLServer) databaseSet() *Databases {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.databases
}

// engineDB is the database the connection's statements run in: the one it
// selected in multi-database mode, else the server's.
func (c *MySQLClient) engineDB() *engine.DB {
	if c.db != nil {
		return c.db
	}
	return c.server.db
}

// selectDatabase makes name the connection's database. In multi-database
// mode it binds the connection to that database's engine and fails with
// MySQL's 1049 for an unknown name.
func (c *MySQLClient) selectDatabase(name string) error {
	if name != "" && !strings.EqualFold(name, "information_schema") && c.server != nil {
		if authenticator, enabled := c.server.authSnapshot(); enabled && authenticator != nil {
			if !authenticator.HasAnyPrivilegeOnDatabase(c.username, name) {
				return &mysqlCodeError{
					code: 1044,
					msg:  fmt.Sprintf("Access denied for user '%s'@'%%' to database '%s'", c.username, name),
				}
			}
		}
	}
	dbs := c.server.databaseSet()
	if dbs == nil || name == "" {
		c.useDatabase(name)
		return nil
	}
	db, ok, err := dbs.Lookup(name)
	if err != nil {
		return err
	}
	if !ok {
		return &mysqlCodeError{code: 1049, msg: fmt.Sprintf("Unknown database '%s'", name)}
	}
	begin := ""
	if current := c.engineDB(); db != current && current != nil && current.InTransaction() {
		// A transaction lives in one database's engine. One that has done
		// nothing yet moves with the connection: mysqldump
		// --single-transaction starts its snapshot before USE db.
		untouched, snapshot := current.TransactionUntouched()
		if !untouched {
			return &mysqlCodeError{code: 1105, msg: "cannot change the database while a transaction has changes open"}
		}
		if _, err := current.Exec(c.ctx, "ROLLBACK"); err != nil {
			return err
		}
		begin = "START TRANSACTION"
		if snapshot {
			begin += " WITH CONSISTENT SNAPSHOT"
		}
	}
	c.bindDatabase(db)
	c.useDatabase(name)
	if begin != "" {
		if _, err := db.Exec(c.ctx, begin); err != nil {
			return err
		}
	}
	return nil
}

// bindDatabase makes db the connection's engine database and remembers it
// for cleanup.
func (c *MySQLClient) bindDatabase(db *engine.DB) {
	c.db = db
	if c.usedDBs == nil {
		c.usedDBs = map[*engine.DB]bool{}
	}
	c.usedDBs[db] = true
}

// connectionDBs lists the engine databases the connection used, for
// releasing its transaction and session state.
func (c *MySQLClient) connectionDBs() []*engine.DB {
	out := []*engine.DB{}
	if c.server.db != nil {
		out = append(out, c.server.db)
	}
	for db := range c.usedDBs {
		if db != c.server.db {
			out = append(out, db)
		}
	}
	return out
}

// mysqlCodeError is an error the protocol sends with a given MySQL code.
type mysqlCodeError struct {
	code uint16
	msg  string
}

func (e *mysqlCodeError) Error() string { return e.msg }

// sendSelectError answers a failed database selection.
func (c *MySQLClient) sendSelectError(err error) error {
	var ce *mysqlCodeError
	if errors.As(err, &ce) {
		return c.sendErrorPacket(ce.code, ce.msg)
	}
	return c.sendEngineError(err)
}

// handleDatabaseStatement answers USE, CREATE DATABASE and DROP DATABASE
// in multi-database mode; handled is false for other statements.
func (c *MySQLClient) handleDatabaseStatement(ctx context.Context, sql string) (bool, error) {
	dbs := c.server.databaseSet()
	if dbs == nil {
		return false, nil
	}
	trimmed := strings.TrimSpace(sql)
	if !hasPrefixIgnoreCase(trimmed, "USE") && !hasPrefixIgnoreCase(trimmed, "CREATE") && !hasPrefixIgnoreCase(trimmed, "DROP") &&
		!hasPrefixIgnoreCase(trimmed, "ALTER") {
		return false, nil
	}
	stmt, err := query.Parse(sql)
	if err != nil {
		return false, nil
	}
	clientIP := ""
	if c.conn != nil {
		clientIP = auth.SourceFromAddr(c.conn.RemoteAddr())
	}
	switch s := stmt.(type) {
	case *query.UseStmt:
		if err := c.selectDatabase(s.Database); err != nil {
			return true, c.sendSelectError(err)
		}
		return true, c.sendOKPacket(0, 0)
	case *query.CreateDatabaseStmt:
		if ok, err := c.requireDatabasePrivilege("CREATE"); !ok {
			c.server.db.LogAdminEvent(c.username, sql, clientIP, errors.New("access denied"))
			return true, err
		}
		if err := dbs.Create(s.Name); err != nil {
			if errors.Is(err, errDatabaseExists) {
				if s.IfNotExists {
					c.noteCondition(1007, fmt.Sprintf("Can't create database '%s'; database exists", s.Name))
					return true, c.sendOKPacket(1, 0)
				}
				return true, c.sendErrorPacket(1007, fmt.Sprintf("Can't create database '%s'; database exists", s.Name))
			}
			c.server.db.LogAdminEvent(c.username, sql, clientIP, err)
			return true, c.sendEngineError(err)
		}
		if s.Collation != "" {
			// The new database's default collation.
			if err := alterDatabaseCollation(ctx, dbs, s.Name, s.Collation); err != nil {
				c.server.db.LogAdminEvent(c.username, sql, clientIP, err)
				return true, c.sendEngineError(err)
			}
		}
		c.server.db.LogAdminEvent(c.username, sql, clientIP, nil)
		return true, c.sendOKPacket(1, 0)
	case *query.AlterDatabaseStmt:
		// ALTER DATABASE naming another database changes that one.
		if s.Name == "" || s.Collation == "" {
			return false, nil
		}
		if strings.EqualFold(s.Name, c.database) {
			return false, nil
		}
		// Authorize BEFORE looking up/opening another database so unauthorized
		// users cannot probe database existence or mount databases on disk.
		if ok, err := c.requireDatabasePrivilege("ALTER"); !ok {
			c.server.db.LogAdminEvent(c.username, sql, clientIP, errors.New("access denied"))
			return true, err
		}
		target, ok, err := dbs.Lookup(s.Name)
		if err != nil {
			return true, c.sendEngineError(err)
		}
		if !ok {
			return true, c.sendErrorPacket(1049, fmt.Sprintf("Unknown database '%s'", s.Name))
		}
		if target == c.engineDB() {
			return false, nil
		}
		if err := alterDatabaseCollation(ctx, dbs, s.Name, s.Collation); err != nil {
			c.server.db.LogAdminEvent(c.username, sql, clientIP, err)
			return true, c.sendEngineError(err)
		}
		c.server.db.LogAdminEvent(c.username, sql, clientIP, nil)
		return true, c.sendOKPacket(1, 0)
	case *query.DropDatabaseStmt:
		if ok, err := c.requireDatabasePrivilege("DROP"); !ok {
			c.server.db.LogAdminEvent(c.username, sql, clientIP, errors.New("access denied"))
			return true, err
		}
		handled, existed, err := dbs.Drop(s.Name)
		if !handled {
			// A name of the default database: the engine drops its objects.
			result, err := c.server.db.Exec(ctx, sql)
			if err != nil {
				c.server.db.LogAdminEvent(c.username, sql, clientIP, err)
				return true, c.sendEngineError(err)
			}
			c.server.db.LogAdminEvent(c.username, sql, clientIP, nil)
			return true, c.sendOKPacket(uint64(result.RowsAffected), 0)
		}
		if err != nil {
			c.server.db.LogAdminEvent(c.username, sql, clientIP, err)
			return true, c.sendEngineError(err)
		}
		if !existed {
			if s.IfExists {
				c.noteCondition(1008, fmt.Sprintf("Can't drop database '%s'; database doesn't exist", s.Name))
				return true, c.sendOKPacket(0, 0)
			}
			return true, c.sendErrorPacket(1008, fmt.Sprintf("Can't drop database '%s'; database doesn't exist", s.Name))
		}
		if strings.EqualFold(c.database, s.Name) {
			c.db = nil
			c.useDatabase("")
		}
		c.server.db.LogAdminEvent(c.username, sql, clientIP, nil)
		return true, c.sendOKPacket(0, 0)
	}
	return false, nil
}

// requireDatabasePrivilege refuses CREATE/ALTER/DROP DATABASE when
// authentication is on and the user lacks the global action privilege
// (MySQL's rule; administrators hold every privilege).
func (c *MySQLClient) requireDatabasePrivilege(action string) (bool, error) {
	authenticator, enabled := c.server.authSnapshot()
	if !enabled || authenticator == nil {
		return true, nil
	}
	if authenticator.HasPermission(c.username, "", "", action) {
		return true, nil
	}
	return false, c.sendErrorPacket(mysqlErrAccessDenied, fmt.Sprintf("Access denied for user '%s' to create or drop databases", c.username))
}

// alterDatabaseCollation sets the default collation of the database name
// selects, through its engine's ALTER DATABASE (which persists it).
func alterDatabaseCollation(ctx context.Context, dbs *Databases, name, collation string) error {
	target, ok, err := dbs.Lookup(name)
	if err != nil || !ok {
		return err
	}
	for _, r := range collation {
		if !(r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return fmt.Errorf("Unknown collation: '%s'", collation) //nolint:staticcheck // MySQL's message (1273)
		}
	}
	_, err = target.Exec(ctx, "ALTER DATABASE COLLATE "+collation)
	return err
}

// noteCondition makes a note the statement's only condition, for a
// statement the protocol answers itself.
func (c *MySQLClient) noteCondition(code int, msg string) {
	if c.session != nil {
		c.session.RecordConditions([]engine.Diagnostic{{Level: "Note", Code: code, Message: msg}})
	}
}
