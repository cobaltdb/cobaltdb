package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// CodedError is an engine error that carries its MySQL error number and
// message as MySQL words it; the protocol sends both unchanged.
type CodedError struct {
	Code uint16
	Msg  string
	Err  error // the engine error it words, if any (errors.Is keeps working)
}

func (e *CodedError) Error() string { return e.Msg }
func (e *CodedError) Unwrap() error { return e.Err }

func codedError(code uint16, format string, args ...interface{}) error {
	return &CodedError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// mysqlPluginDir is the plugin directory MySQL's messages name (the
// official MySQL 8.4 server's).
const mysqlPluginDir = "/usr/lib64/mysql/plugin/"

// builtinPlugins are MySQL 8.4's built-in plugins (information_schema
// PLUGINS without a library), lower-cased: UNINSTALL PLUGIN of one is
// 1619 and INSTALL PLUGIN of one 1125.
var builtinPlugins = func() map[string]bool {
	m := make(map[string]bool)
	for _, n := range strings.Fields(`ARCHIVE binlog BLACKHOLE caching_sha2_password CSV daemon_keyring_proxy_plugin
		FEDERATED InnoDB INNODB_BUFFER_PAGE INNODB_BUFFER_PAGE_LRU INNODB_BUFFER_POOL_STATS INNODB_CACHED_INDEXES
		INNODB_CMP INNODB_CMPMEM INNODB_CMPMEM_RESET INNODB_CMP_PER_INDEX INNODB_CMP_PER_INDEX_RESET INNODB_CMP_RESET
		INNODB_COLUMNS INNODB_FT_BEING_DELETED INNODB_FT_CONFIG INNODB_FT_DEFAULT_STOPWORD INNODB_FT_DELETED
		INNODB_FT_INDEX_CACHE INNODB_FT_INDEX_TABLE INNODB_INDEXES INNODB_METRICS INNODB_SESSION_TEMP_TABLESPACES
		INNODB_TABLES INNODB_TABLESPACES INNODB_TABLESTATS INNODB_TEMP_TABLE_INFO INNODB_TRX INNODB_VIRTUAL MEMORY
		MRG_MYISAM MyISAM mysqlx mysqlx_cache_cleaner mysql_native_password ndbcluster ndbinfo
		ndb_transid_mysql_connection_map ngram PERFORMANCE_SCHEMA sha256_password sha2_cache_cleaner TempTable`) {
		m[strings.ToLower(n)] = true
	}
	for _, p := range catalog.ServerPlugins {
		m[strings.ToLower(p.Name)] = true
	}
	return m
}()

// persistedVariables are the names SET PERSIST / PERSIST_ONLY set since
// the server started (MySQL keeps them in mysqld-auto.cnf), which RESET
// PERSIST removes.
type persistedVariables struct {
	mu    sync.Mutex
	names map[string]bool
}

func (p *persistedVariables) add(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.names == nil {
		p.names = make(map[string]bool)
	}
	p.names[strings.ToLower(name)] = true
}

// remove drops name ("" all) and reports whether it was persisted.
func (p *persistedVariables) remove(name string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if name == "" {
		p.names = nil
		return true
	}
	n := strings.ToLower(name)
	if !p.names[n] {
		return false
	}
	delete(p.names, n)
	return true
}

// notePersistedAssignment records a SET PERSIST / PERSIST_ONLY target.
func (db *DB) notePersistedAssignment(name string) {
	n := strings.ToUpper(strings.ReplaceAll(name, " ", ""))
	n = strings.TrimPrefix(n, "@@")
	for _, p := range []string{"PERSIST_ONLY.", "PERSIST.", "PERSIST_ONLY", "PERSIST"} {
		if strings.HasPrefix(n, p) {
			db.persisted.add(systemVarName(n[len(p):]))
			return
		}
	}
}

// executeServerAdmin answers a server administration statement as a MySQL
// 8.4 server without a binary log, keyring or clone plugin does.
func (db *DB) executeServerAdmin(ctx context.Context, s *query.ServerAdminStmt) (Result, error) {
	_ = ctx
	switch s.Action {
	case "RESET PERSIST":
		if db.persisted.remove(s.Name) {
			return Result{}, nil
		}
		err := codedError(3615, "Variable %s does not exist in persisted config file", s.Name)
		if s.IfExists {
			catalog.NoteWarning(err)
			return Result{}, nil
		}
		return Result{}, err
	case "PURGE BINARY LOGS", "RESET BINARY LOGS":
		return Result{}, nil // no binary log
	case "ALTER INSTANCE":
		switch s.Detail {
		case "ROTATE INNODB MASTER KEY":
			return Result{}, codedError(3185, "Can't find master key from keyring, please check in the server log if a keyring is loaded and initialized successfully.")
		case "ROTATE BINLOG MASTER KEY":
			return Result{}, codedError(3805, "Cannot rotate binary log master key when 'binlog-encryption' is off.")
		case "RELOAD KEYRING":
			return Result{}, codedError(4035, "Keyring reload failed. Please check error log for more details.")
		}
		return Result{}, nil // RELOAD TLS, redo log switches
	case "INSTALL COMPONENT":
		urn := s.Name
		scheme, rest, ok := strings.Cut(urn, "://")
		switch {
		case !ok:
			return Result{}, codedError(3527, "Cannot find schema in specified URN: '%s'.", urn)
		case scheme != "file":
			return Result{}, codedError(3528, "Cannot acquire scheme load service implementation for schema '%s' in specified URN: '%s'.", scheme, urn)
		case strings.Contains(rest, "/"):
			return Result{}, codedError(3529, "Cannot load component from specified URN: '%s'.", urn)
		}
		return Result{}, cannotOpenLibrary(rest + ".so")
	case "UNINSTALL COMPONENT":
		return Result{}, codedError(3537, "Component specified by URN '%s' to unload has not been loaded before.", s.Name)
	case "INSTALL PLUGIN":
		if builtinPlugins[strings.ToLower(s.Name)] {
			return Result{}, codedError(1125, "Function '%s' already exists", s.Name)
		}
		if strings.ContainsAny(s.Library, "/\\") {
			return Result{}, codedError(1124, "No paths allowed for shared library")
		}
		return Result{}, cannotOpenLibrary(s.Library)
	case "UNINSTALL PLUGIN":
		if builtinPlugins[strings.ToLower(s.Name)] {
			return Result{}, codedError(1619, "Built-in plugins cannot be deleted")
		}
		return Result{}, codedError(1305, "PLUGIN %s does not exist", s.Name)
	case "CLONE":
		return Result{}, codedError(1524, "Plugin 'clone' is not loaded")
	}
	return Result{}, errors.New("unsupported server administration statement")
}

// cannotOpenLibrary is MySQL's 1126 for a library not in the plugin
// directory.
func cannotOpenLibrary(lib string) error {
	path := mysqlPluginDir + lib
	reason := "cannot open shared object file: No such file or directory"
	if lib == "" {
		reason = "cannot read file data: Is a directory"
	}
	return codedError(1126, "Can't open shared library '%s' (errno: 11 %s: %s)", path, path, reason)
}
