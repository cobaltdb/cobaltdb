// Package cobaltdb provides a native Go SDK for CobaltDB
package cobaltdb

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
	"github.com/cobaltdb/cobaltdb/pkg/util"
)

// toLowerFast is deprecated: use util.ToLowerFast.
func toLowerFast(s string) string { return util.ToLowerFast(s) }

func init() {
	sql.Register("cobaltdb", &Driver{})
}

// Driver implements the database/sql/driver interface
type Driver struct{}

// Open opens a new database connection
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}

	db, err := Open(cfg)
	if err != nil {
		return nil, err
	}

	return &conn{db: db, cfg: cfg, session: engine.NewSession()}, nil
}

// OpenConnector implements driver.DriverContext
func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{cfg: cfg, driver: d}, nil
}

// connector implements driver.Connector and io.Closer (invoked by database/sql.DB.Close).
type connector struct {
	cfg    *Config
	driver *Driver
	mu     sync.Mutex
	shared *DB
	closed bool
	refs   int
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed {
		return nil, ErrConnClosed
	}
	if c.shared == nil {
		db, err := Open(c.cfg)
		if err != nil {
			return nil, err
		}
		c.shared = db
	}

	c.refs++
	return &conn{db: c.shared, cfg: c.cfg, connector: c, session: engine.NewSession()}, nil
}

// Close rejects new connections and closes the shared database after its last connection returns.
func (c *connector) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.shared != nil && c.refs == 0 {
		err := c.shared.Close()
		c.shared = nil
		return err
	}
	return nil
}

func (c *connector) Driver() driver.Driver {
	return c.driver
}

// Config holds database configuration
type Config struct {
	Host            string
	Port            int
	Database        string
	Username        string
	Password        string
	SSLMode         string
	SSLCert         string
	SSLKey          string
	SSLRootCert     string
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
	MaxConnections  int
	MaxIdleTime     time.Duration
	MaxLifetime     time.Duration
	ApplicationName string
	// Engine-specific options
	CacheSize            int   // buffer pool pages of 4 KiB (default 32768 = 128 MiB)
	WALEnabled           *bool // nil = use default (true)
	SyncMode             string
	ReadOnly             bool      // open existing database strictly read-only
	RecoverMaxLSN        uint64    // optional WAL PITR upper LSN bound (0 = full recovery)
	RecoverUntilTime     time.Time // optional WAL PITR commit timestamp bound (zero = full recovery)
	WALArchiveDir        string    // optional directory where checkpoints archive retired WAL segments
	RecoverWALArchiveDir string    // optional directory of archived WAL segments to replay during PITR open
	EncryptionKey        []byte    // optional 32-byte AES-256-GCM encryption-at-rest key
}

const maxDSNBytes = 16 << 10

// DefaultConfig returns default configuration
func DefaultConfig() *Config {
	return &Config{
		Host:           "localhost",
		Port:           4200,
		Database:       "cobaltdb",
		SSLMode:        "prefer",
		ConnectTimeout: 30 * time.Second,
		QueryTimeout:   60 * time.Second,
		MaxConnections: 10,
		MaxIdleTime:    30 * time.Minute,
		MaxLifetime:    1 * time.Hour,
		CacheSize:      32768, // engine.DefaultOptions()'s buffer pool
		WALEnabled:     engine.BoolPtr(true),
		SyncMode:       "normal",
	}
}

func normalizeConfig(cfg *Config) *Config {
	if cfg == nil {
		return DefaultConfig()
	}

	defaults := DefaultConfig()
	normalized := *cfg
	if len(cfg.EncryptionKey) > 0 {
		normalized.EncryptionKey = append([]byte(nil), cfg.EncryptionKey...)
	}
	if normalized.Host == "" {
		normalized.Host = defaults.Host
	}
	if normalized.Port <= 0 {
		normalized.Port = defaults.Port
	}
	if normalized.Database == "" {
		normalized.Database = defaults.Database
	}
	if normalized.SSLMode == "" {
		normalized.SSLMode = defaults.SSLMode
	}
	if normalized.ConnectTimeout <= 0 {
		normalized.ConnectTimeout = defaults.ConnectTimeout
	}
	if normalized.QueryTimeout <= 0 {
		normalized.QueryTimeout = defaults.QueryTimeout
	}
	if normalized.MaxConnections <= 0 {
		normalized.MaxConnections = defaults.MaxConnections
	}
	if normalized.MaxIdleTime <= 0 {
		normalized.MaxIdleTime = defaults.MaxIdleTime
	}
	if normalized.MaxLifetime <= 0 {
		normalized.MaxLifetime = defaults.MaxLifetime
	}
	if normalized.CacheSize <= 0 {
		normalized.CacheSize = defaults.CacheSize
	}
	if normalized.WALEnabled == nil {
		normalized.WALEnabled = defaults.WALEnabled
	}
	if normalized.SyncMode == "" {
		normalized.SyncMode = defaults.SyncMode
	}
	return &normalized
}

// ParseDSN parses a connection string
func ParseDSN(dsn string) (*Config, error) {
	cfg := DefaultConfig()

	if len(dsn) > maxDSNBytes {
		return nil, fmt.Errorf("DSN too large: maximum allowed size is %d bytes", maxDSNBytes)
	}

	// Handle :memory: database
	if dsn == ":memory:" {
		cfg.Database = ":memory:"
		return cfg, nil
	}

	// file:PATH[?cache=PAGES] names the database file. It used to be parsed
	// as a key=value list, so the path was ignored and ./cobaltdb opened.
	if strings.HasPrefix(dsn, "file:") {
		rest := strings.TrimPrefix(strings.TrimPrefix(dsn, "file:"), "//")
		path, query, _ := strings.Cut(rest, "?")
		if path == "" {
			return nil, fmt.Errorf("invalid DSN: file: needs a path")
		}
		cfg.Database = path
		if query != "" {
			q, err := url.ParseQuery(query)
			if err != nil {
				return nil, fmt.Errorf("invalid DSN: %w", err)
			}
			for key := range q {
				switch key {
				case "cache", "sync", "readonly", "wal", "recover_max_lsn", "recover_until", "wal_archive_dir", "recover_wal_archive_dir":
				default:
					return nil, fmt.Errorf("invalid DSN: unknown file: option %q", key)
				}
			}
			if v := q.Get("cache"); v != "" {
				n, err := strconv.Atoi(v)
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("invalid DSN: cache must be a positive page count")
				}
				cfg.CacheSize = n
			}
			if v := q.Get("sync"); v != "" {
				switch strings.ToLower(v) {
				case "full", "normal", "off":
					cfg.SyncMode = strings.ToLower(v)
				default:
					return nil, fmt.Errorf("invalid DSN: sync must be full, normal, or off")
				}
			}
			if v := q.Get("readonly"); v != "" {
				b, err := strconv.ParseBool(v)
				if err != nil {
					return nil, fmt.Errorf("invalid DSN: readonly must be true or false")
				}
				cfg.ReadOnly = b
			}
			if v := q.Get("wal"); v != "" {
				b, err := strconv.ParseBool(v)
				if err != nil {
					return nil, fmt.Errorf("invalid DSN: wal must be true or false")
				}
				cfg.WALEnabled = engine.BoolPtr(b)
			}
			if v := q.Get("recover_max_lsn"); v != "" {
				n, err := strconv.ParseUint(v, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("invalid DSN: recover_max_lsn must be a non-negative integer")
				}
				cfg.RecoverMaxLSN = n
			}
			if v := q.Get("recover_until"); v != "" {
				ts, err := time.Parse(time.RFC3339Nano, v)
				if err != nil {
					return nil, fmt.Errorf("invalid DSN: recover_until must be RFC3339: %w", err)
				}
				cfg.RecoverUntilTime = ts
			}
			if v := q.Get("wal_archive_dir"); v != "" {
				cfg.WALArchiveDir = v
			}
			if v := q.Get("recover_wal_archive_dir"); v != "" {
				cfg.RecoverWALArchiveDir = v
			}
		}
		return cfg, nil
	}

	// A bare DSN is the database path. It used to be ignored, so
	// sql.Open("cobaltdb", "/data/app.db") silently opened ./cobaltdb.
	if trimmed := strings.TrimSpace(dsn); trimmed != "" && !strings.Contains(dsn, "=") && !strings.HasPrefix(dsn, "cobaltdb://") {
		cfg.Database = trimmed
		return cfg, nil
	}

	// Handle key=value format
	if strings.Contains(dsn, "=") {
		pairs, err := splitDSNPairs(dsn)
		if err != nil {
			return nil, err
		}
		for _, pair := range pairs {
			parts := strings.SplitN(pair, "=", 2)
			if len(parts) != 2 {
				continue
			}
			key := strings.TrimSpace(parts[0])
			value := strings.TrimSpace(parts[1])
			if strings.HasPrefix(value, "\"") {
				decoded, err := strconv.Unquote(value)
				if err != nil {
					return nil, fmt.Errorf("invalid quoted DSN value: %w", err)
				}
				value = decoded
			}

			switch toLowerFast(key) {
			case "host", "hostname":
				cfg.Host = value
			case "port":
				p, err := parsePort(value)
				if err != nil {
					return nil, fmt.Errorf("invalid port: %w", err)
				}
				cfg.Port = p
			case "database", "dbname":
				cfg.Database = value
			case "user", "username":
				cfg.Username = value
			case "password", "pass":
				cfg.Password = value
			case "sslmode":
				cfg.SSLMode = value
			case "sslcert":
				cfg.SSLCert = value
			case "sslkey":
				cfg.SSLKey = value
			case "sslrootcert":
				cfg.SSLRootCert = value
			case "connect_timeout":
				d, err := time.ParseDuration(value)
				if err != nil {
					return nil, fmt.Errorf("invalid connect_timeout: %w", err)
				}
				cfg.ConnectTimeout = d
			case "query_timeout":
				d, err := time.ParseDuration(value)
				if err != nil {
					return nil, fmt.Errorf("invalid query_timeout: %w", err)
				}
				cfg.QueryTimeout = d
			case "max_conns":
				n, err := strconv.Atoi(value)
				if err != nil {
					return nil, fmt.Errorf("invalid max_conns: %w", err)
				}
				cfg.MaxConnections = n
			case "cache":
				n, err := strconv.Atoi(value)
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("invalid DSN: cache must be a positive page count")
				}
				cfg.CacheSize = n
			case "wal", "readonly":
				b, err := strconv.ParseBool(value)
				if err != nil {
					return nil, fmt.Errorf("invalid DSN: %s must be true or false", key)
				}
				if toLowerFast(key) == "wal" {
					cfg.WALEnabled = engine.BoolPtr(b)
				} else {
					cfg.ReadOnly = b
				}
			case "sync":
				v := strings.ToLower(value)
				if v != "full" && v != "normal" && v != "off" {
					return nil, fmt.Errorf("invalid DSN: sync must be full, normal, or off")
				}
				cfg.SyncMode = v
			case "application_name":
				cfg.ApplicationName = value
			}
		}
	}

	// Handle URL format
	if strings.HasPrefix(dsn, "cobaltdb://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return nil, fmt.Errorf("invalid DSN: %w", err)
		}
		cfg.Host = u.Hostname()
		if u.Port() != "" {
			port, err := parsePort(u.Port())
			if err != nil {
				return nil, fmt.Errorf("invalid port: %w", err)
			}
			cfg.Port = port
		} else if hasInvalidURLPort(u.Host) {
			return nil, fmt.Errorf("invalid port")
		}
		cfg.Database = strings.TrimPrefix(u.Path, "/")
		if u.User != nil {
			cfg.Username = u.User.Username()
			cfg.Password, _ = u.User.Password()
		}
		// Parse query parameters
		q := u.Query()
		if v := q.Get("sslmode"); v != "" {
			cfg.SSLMode = v
		}
	}

	return cfg, nil
}

func parsePort(value string) (int, error) {
	p, err := strconv.Atoi(value)
	if err != nil {
		return 0, err
	}
	if p < 1 || p > 65535 {
		return 0, fmt.Errorf("port out of range")
	}
	return p, nil
}

func hasInvalidURLPort(host string) bool {
	if host == "" {
		return false
	}
	if strings.HasPrefix(host, "[") {
		// IPv6 address with a colon after the closing bracket (empty port)
		end := strings.LastIndex(host, "]")
		if end < 0 {
			return false
		}
		return len(host) > end+1 && host[end+1] == ':'
	}
	// Non-bracketed host: a single colon means a trailing colon (empty port)
	return strings.Count(host, ":") == 1
}

// splitDSNPairs keeps quoted values intact, including escaped quotes and separators.
func splitDSNPairs(dsn string) ([]string, error) {
	separator := func(c byte) bool { return c == ' ' || c == ';' || c == '\t' || c == '\n' || c == '\r' }
	var pairs []string
	for i := 0; i < len(dsn); {
		for i < len(dsn) && separator(dsn[i]) {
			i++
		}
		start := i
		for i < len(dsn) && !separator(dsn[i]) {
			if dsn[i] == '=' && i+1 < len(dsn) && dsn[i+1] == '"' {
				i += 2
				closed := false
				for i < len(dsn) {
					if dsn[i] == '\\' {
						i += 2
						continue
					}
					if dsn[i] == '"' {
						i++
						closed = true
						break
					}
					i++
				}
				if !closed {
					return nil, fmt.Errorf("invalid DSN: unterminated quoted value")
				}
				if i < len(dsn) && !separator(dsn[i]) {
					return nil, fmt.Errorf("invalid DSN: characters after quoted value")
				}
				break
			}
			i++
		}
		if i > start {
			pairs = append(pairs, dsn[start:i])
		}
	}
	return pairs, nil
}

func quoteDSNValue(value string) string {
	if strings.ContainsAny(value, " \t\n\r;\"") {
		return strconv.Quote(value)
	}
	return value
}

// FormatDSN formats a Config into a DSN string
func (cfg *Config) FormatDSN() string {
	parts := []string{
		fmt.Sprintf("host=%s", quoteDSNValue(cfg.Host)),
		fmt.Sprintf("port=%d", cfg.Port),
		fmt.Sprintf("database=%s", quoteDSNValue(cfg.Database)),
	}
	if cfg.Username != "" {
		parts = append(parts, fmt.Sprintf("user=%s", quoteDSNValue(cfg.Username)))
	}
	if cfg.Password != "" {
		parts = append(parts, fmt.Sprintf("password=%s", quoteDSNValue(cfg.Password)))
	}
	if cfg.SSLMode != "" {
		parts = append(parts, fmt.Sprintf("sslmode=%s", quoteDSNValue(cfg.SSLMode)))
	}
	if cfg.CacheSize > 0 {
		parts = append(parts, fmt.Sprintf("cache=%d", cfg.CacheSize))
	}
	if cfg.WALEnabled != nil {
		parts = append(parts, fmt.Sprintf("wal=%t", *cfg.WALEnabled))
	}
	parts = append(parts, fmt.Sprintf("readonly=%t", cfg.ReadOnly))
	if cfg.SyncMode != "" {
		parts = append(parts, "sync="+quoteDSNValue(cfg.SyncMode))
	}
	return strings.Join(parts, " ")
}

// DB represents a database connection. It is safe for concurrent use
// by multiple goroutines: all exported methods hold internal locks as
// needed. DB may be shared across goroutines. Callers should use
// *DB directly (not *engine.DB) for all database operations.
//
// The embedded *engine.DB is also safe for concurrent use; the SDK DB
// adds an additional closed check on top of engine.DB's own shutdown
// guard. To close the database cleanly, call DB.Close and wait for it
// to return before discarding the DB.
type DB struct {
	*engine.DB
	cfg    *Config
	mu     sync.RWMutex
	closed bool
}

// ErrRemoteNotSupported reports a configuration that asks for a network
// server or credentials. This SDK runs the database in-process: it opens
// Config.Database as a local file and has no client for a remote server, so
// such settings used to be silently ignored. Connect to a CobaltDB server
// with a MySQL driver instead.
var ErrRemoteNotSupported = errors.New("cobaltdb SDK: the database runs in-process; host, port, user, password and TLS settings are not supported (connect to a CobaltDB server with a MySQL driver)")

// checkEmbeddedConfig rejects settings this in-process SDK cannot honor.
// The defaults (localhost:4200, sslmode=prefer) are accepted.
func checkEmbeddedConfig(cfg *Config) error {
	var unsupported []string
	if cfg.Host != "" && !strings.EqualFold(cfg.Host, "localhost") {
		unsupported = append(unsupported, "host="+cfg.Host)
	}
	if cfg.Port != 0 && cfg.Port != DefaultConfig().Port {
		unsupported = append(unsupported, "port="+strconv.Itoa(cfg.Port))
	}
	if cfg.Username != "" {
		unsupported = append(unsupported, "user")
	}
	if cfg.Password != "" {
		unsupported = append(unsupported, "password")
	}
	switch strings.ToLower(cfg.SSLMode) {
	case "", "prefer", "disable", "allow":
	default:
		unsupported = append(unsupported, "sslmode="+cfg.SSLMode)
	}
	if cfg.SSLCert != "" || cfg.SSLKey != "" || cfg.SSLRootCert != "" {
		unsupported = append(unsupported, "sslcert/sslkey/sslrootcert")
	}
	if len(unsupported) > 0 {
		return fmt.Errorf("%w: %s", ErrRemoteNotSupported, strings.Join(unsupported, ", "))
	}
	return nil
}

// Open opens a database connection
func Open(cfg *Config) (*DB, error) {
	cfg = normalizeConfig(cfg)
	if err := checkEmbeddedConfig(cfg); err != nil {
		return nil, err
	}

	// Start from the engine's defaults: an Options built from scratch has
	// the scheduler, automatic checkpoints and autovacuum off.
	opts := engine.DefaultOptions()
	opts.CoreStorage.CacheSize = cfg.CacheSize
	opts.CoreStorage.WALEnabled = cfg.WALEnabled
	opts.CoreStorage.InMemory = cfg.Database == ":memory:"
	opts.CoreStorage.ReadOnly = cfg.ReadOnly
	opts.CoreStorage.RecoverMaxLSN = cfg.RecoverMaxLSN
	opts.CoreStorage.RecoverUntilTime = cfg.RecoverUntilTime
	opts.CoreStorage.WALArchiveDir = cfg.WALArchiveDir
	opts.CoreStorage.RecoverWALArchiveDir = cfg.RecoverWALArchiveDir
	if len(cfg.EncryptionKey) > 0 {
		opts.Security.EncryptionKey = append([]byte(nil), cfg.EncryptionKey...)
	}
	opts.ConnectionPool.MaxConnections = cfg.MaxConnections
	opts.ConnectionPool.ConnectionTimeout = cfg.ConnectTimeout
	opts.ConnectionPool.QueryTimeout = cfg.QueryTimeout

	// Set sync mode
	switch cfg.SyncMode {
	case "off":
		opts.CoreStorage.SyncMode = engine.SyncOff
	case "full":
		opts.CoreStorage.SyncMode = engine.SyncFull
	default:
		opts.CoreStorage.SyncMode = engine.SyncNormal
	}

	db, err := engine.Open(cfg.Database, opts)
	if err != nil {
		return nil, err
	}

	return &DB{DB: db, cfg: cfg}, nil
}

// Close closes the database connection
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return nil
	}

	db.closed = true
	return db.DB.Close()
}

// Ping checks if the database is accessible
func (db *DB) Ping(ctx context.Context) error {
	rows, err := db.Query(ctx, "SELECT 1")
	if err != nil {
		return err
	}
	return rows.Close()
}

// WithTx executes fn inside a transaction, committing if fn returns nil and
// rolling back on error or panic (re-panicking after rollback).
func (db *DB) WithTx(ctx context.Context, fn func(tx *engine.Tx) error) (err error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback()
			panic(r)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Stats returns database statistics
func (db *DB) Stats() Stats {
	if db == nil {
		return Stats{}
	}
	db.mu.RLock()
	closed := db.closed || db.DB == nil
	db.mu.RUnlock()
	if closed {
		return Stats{}
	}
	return Stats{
		OpenConnections: 1,
		InUse:           0,
		Idle:            1,
	}
}

// Stats holds database statistics
type Stats struct {
	OpenConnections int
	InUse           int
	Idle            int
	WaitCount       int64
	WaitDuration    time.Duration
}

// conn implements driver.Conn. Per the database/sql/driver.Conn contract,
// a single *conn is NOT safe for concurrent use by multiple goroutines.
// All exported methods (ExecContext, QueryContext, BeginTx, Close) hold
// an internal mutex for the duration of the operation to prevent racing
// with concurrent Close calls. Callers must not share a single *conn
// across goroutines; instead, each goroutine should obtain its own
// connection via DB.Query or DB.Exec (which manages a connection pool).
type conn struct {
	db        *DB
	cfg       *Config
	connector *connector
	session   *engine.Session
	activeTx  *engine.Tx
	mu        sync.Mutex
	closed    bool
}

func (c *conn) withSession(ctx context.Context) context.Context {
	if c.session == nil {
		c.session = engine.NewSession()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return engine.WithSession(ctx, c.session)
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	return &stmt{conn: c, query: query}, nil
}

func (c *conn) ensureOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrConnClosed
	}
	return nil
}

// Ping implements driver.Pinger so sql.DB.Ping verifies the underlying engine.
func (c *conn) Ping(ctx context.Context) error {
	c.mu.Lock()
	closed := c.closed
	db := c.db
	c.mu.Unlock()
	if closed || db == nil {
		return driver.ErrBadConn
	}
	if err := db.Ping(ctx); err != nil {
		if errors.Is(err, engine.ErrDatabaseClosed) {
			return driver.ErrBadConn
		}
		return err
	}
	return nil
}

// IsValid implements driver.Validator for database/sql pool health checks.
func (c *conn) IsValid() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.db != nil
}

// ResetSession implements driver.SessionResetter so pooled connections do not
// carry stale transaction or session state between requests.
func (c *conn) ResetSession(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.db == nil {
		return driver.ErrBadConn
	}
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
		c.activeTx = nil
	}
	return nil
}

// CheckNamedValue implements driver.NamedValueChecker so Go integer, unsigned,
// float32, and time.Time parameters bind cleanly via database/sql.
func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	if nv == nil {
		return nil
	}
	if nv.Name != "" {
		return fmt.Errorf("cobaltdb: named parameters (%s) are not supported; use positional '?'", nv.Name)
	}
	switch v := nv.Value.(type) {
	case nil, int64, float64, bool, []byte, string:
		return nil
	case time.Time:
		nv.Value = v.UTC().Format("2006-01-02 15:04:05.999999")
		return nil
	case int:
		nv.Value = int64(v)
		return nil
	case int32:
		nv.Value = int64(v)
		return nil
	case int16:
		nv.Value = int64(v)
		return nil
	case int8:
		nv.Value = int64(v)
		return nil
	case uint:
		if uint64(v) <= math.MaxInt64 {
			nv.Value = int64(v)
		} else {
			nv.Value = strconv.FormatUint(uint64(v), 10)
		}
		return nil
	case uint64:
		if v <= math.MaxInt64 {
			nv.Value = int64(v)
		} else {
			nv.Value = strconv.FormatUint(v, 10)
		}
		return nil
	case uint32:
		nv.Value = int64(v)
		return nil
	case uint16:
		nv.Value = int64(v)
		return nil
	case uint8:
		nv.Value = int64(v)
		return nil
	case float32:
		nv.Value = float64(v)
		return nil
	default:
		val, err := driver.DefaultParameterConverter.ConvertValue(v)
		if err != nil {
			return err
		}
		nv.Value = val
		return nil
	}
}

func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}

	c.closed = true
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
		c.activeTx = nil
	}
	if c.connector == nil {
		if c.db != nil {
			return c.db.Close()
		}
		return nil
	}

	// Keep c.connector.shared alive across idle pool evictions so :memory:
	// databases are not wiped when SetConnMaxIdleTime closes idle conns.
	// connector.Close() (invoked by sql.DB.Close) closes the shared DB.
	c.connector.mu.Lock()
	defer c.connector.mu.Unlock()
	if c.connector.refs > 0 {
		c.connector.refs--
	}
	if c.connector.closed && c.connector.refs == 0 && c.connector.shared != nil {
		err := c.connector.shared.Close()
		c.connector.shared = nil
		return err
	}

	return nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	// Hold lock for the entire operation to avoid racing with Close.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrConnClosed
	}
	if c.activeTx != nil {
		return nil, errors.New("transaction already in progress on connection")
	}
	var txnOpts *txn.Options
	needOpts := opts.ReadOnly || opts.Isolation != driver.IsolationLevel(sql.LevelDefault)
	if needOpts {
		txnOpts = txn.DefaultOptions()
		txnOpts.ReadOnly = opts.ReadOnly
		switch sql.IsolationLevel(opts.Isolation) {
		case sql.LevelDefault:
			// Use engine default (SnapshotIsolation / READ COMMITTED + lost-update check)
		case sql.LevelReadCommitted:
			txnOpts.Isolation = txn.ReadCommitted
		case sql.LevelRepeatableRead, sql.LevelSnapshot:
			txnOpts.Isolation = txn.RepeatableRead
		case sql.LevelSerializable:
			return nil, fmt.Errorf("%w: SERIALIZABLE requested", engine.ErrIsolationNotSupported)
		default:
			return nil, fmt.Errorf("%w: %s", engine.ErrIsolationNotSupported, sql.IsolationLevel(opts.Isolation).String())
		}
	}
	etx, err := c.db.DB.BeginWith(c.withSession(ctx), txnOpts)
	if err != nil {
		return nil, err
	}
	etx.Park()
	c.activeTx = etx
	return &tx{conn: c, etx: etx}, nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// Hold lock for the entire operation to avoid racing with Close.
	// c.closed is set before c.db.Close() is called, so checking
	// c.closed here prevents Exec on a closed connection.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrConnClosed
	}

	// Convert NamedValue to interface{}
	values := make([]interface{}, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}

	sctx := c.withSession(ctx)
	var (
		result engine.Result
		err    error
	)
	if c.activeTx != nil {
		result, err = c.activeTx.Exec(sctx, query, values...)
		c.activeTx.Park()
	} else {
		result, err = c.db.Exec(sctx, query, values...)
	}
	if err != nil {
		return nil, err
	}

	return &execResult{rowsAffected: result.RowsAffected, lastID: result.LastInsertID}, nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	// Hold lock for the entire operation to avoid racing with Close.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrConnClosed
	}

	// Convert NamedValue to interface{}
	values := make([]interface{}, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}

	sctx := c.withSession(ctx)
	var (
		rows *engine.Rows
		err  error
	)
	if c.activeTx != nil {
		rows, err = c.activeTx.Query(sctx, query, values...)
		c.activeTx.Park()
	} else {
		rows, err = c.db.Query(sctx, query, values...)
	}
	if err != nil {
		return nil, err
	}

	return &driverRows{rows: rows}, nil
}

// stmt implements driver.Stmt
type stmt struct {
	conn  *conn
	query string
}

func (s *stmt) Close() error {
	return nil
}

func (s *stmt) NumInput() int {
	return -1 // Unknown
}

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), namedValues(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), namedValues(args))
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

// tx implements driver.Tx backed by *engine.Tx so cross-goroutine Rollback
// (such as database/sql's context-cancellation awaitDone goroutine) cleanly
// rebinds and rolls back the exact transaction.
type tx struct {
	conn *conn
	etx  *engine.Tx
	mu   sync.Mutex
	done bool
}

func (t *tx) Commit() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errors.New("transaction already completed")
	}
	t.conn.mu.Lock()
	defer t.conn.mu.Unlock()
	if t.conn.closed {
		return ErrConnClosed
	}
	t.done = true
	if t.conn.activeTx == t.etx {
		t.conn.activeTx = nil
	}
	return t.etx.Commit()
}

func (t *tx) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errors.New("transaction already completed")
	}
	t.conn.mu.Lock()
	defer t.conn.mu.Unlock()
	if t.conn.closed {
		return ErrConnClosed
	}
	t.done = true
	if t.conn.activeTx == t.etx {
		t.conn.activeTx = nil
	}
	return t.etx.Rollback()
}

// execResult implements driver.Result
type execResult struct {
	rowsAffected int64
	lastID       int64
}

func (r *execResult) LastInsertId() (int64, error) {
	return r.lastID, nil
}

func (r *execResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

// driverRows implements driver.Rows
type driverRows struct {
	rows *engine.Rows
	cols []string
	done bool
}

func (r *driverRows) Columns() []string {
	if r.cols == nil {
		r.cols = r.rows.Columns()
	}
	return r.cols
}

func (r *driverRows) Close() error {
	if r.done {
		return nil
	}
	r.done = true
	return r.rows.Close()
}

func (r *driverRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		return io.EOF
	}

	// Allocate slice to scan into
	values := make([]interface{}, len(r.Columns()))
	for i := range values {
		values[i] = new(interface{})
	}

	// Convert to []interface{} for Scan
	scanDest := make([]interface{}, len(values))
	copy(scanDest, values)

	if err := r.rows.Scan(scanDest...); err != nil {
		return err
	}

	// Extract and normalize values to valid database/sql/driver.Value types
	// (int64, float64, bool, []byte, string, time.Time, or nil).
	for i, v := range values {
		var raw interface{}
		if ptr, ok := v.(*interface{}); ok {
			raw = *ptr
		} else {
			raw = v
		}
		dest[i] = normalizeDriverValue(raw)
	}

	return nil
}

func normalizeDriverValue(v interface{}) driver.Value {
	switch x := v.(type) {
	case nil, int64, float64, bool, []byte, string, time.Time:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case int16:
		return int64(x)
	case int8:
		return int64(x)
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x)
		}
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x)
		}
		return strconv.FormatUint(x, 10)
	case uint32:
		return int64(x)
	case uint16:
		return int64(x)
	case uint8:
		return int64(x)
	case float32:
		return float64(x)
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

// ColumnTypeDatabaseTypeName returns the declared database type name when known.
func (r *driverRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.Columns()) {
		return ""
	}
	if hints := r.rows.ColumnTypeHints(); index < len(hints) && hints[index] != "" {
		h := strings.ToUpper(hints[index])
		if i := strings.IndexByte(h, '('); i >= 0 {
			h = h[:i]
		}
		if h == "DECLTEXT" {
			return "TEXT"
		}
		return strings.TrimSpace(h)
	}
	return "TEXT"
}

// ColumnTypeScanType implements driver.RowsColumnTypeScanType.
func (r *driverRows) ColumnTypeScanType(index int) reflect.Type {
	switch r.ColumnTypeDatabaseTypeName(index) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT", "YEAR":
		return reflect.TypeOf(int64(0))
	case "REAL", "FLOAT", "DOUBLE", "DOUBLE PRECISION", "DECIMAL", "NUMERIC":
		return reflect.TypeOf(float64(0))
	case "BOOL", "BOOLEAN":
		return reflect.TypeOf(false)
	case "BLOB", "BINARY", "VARBINARY", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB":
		return reflect.TypeOf([]byte(nil))
	case "TEXT", "VARCHAR", "CHAR", "JSON", "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return reflect.TypeOf("")
	default:
		return reflect.TypeOf(new(any)).Elem()
	}
}

// Helper functions

func namedValues(args []driver.Value) []driver.NamedValue {
	result := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		result[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
	}
	return result
}

// Row is a helper for scanning single rows
type Row struct {
	err error
}

func (r *Row) Scan(dest ...interface{}) error {
	return r.err
}

// NullString represents a nullable string
type NullString struct {
	String string
	Valid  bool
}

// Scan implements the Scanner interface
func (ns *NullString) Scan(value interface{}) error {
	if value == nil {
		ns.String, ns.Valid = "", false
		return nil
	}
	ns.Valid = true
	switch v := value.(type) {
	case string:
		ns.String = v
	case []byte:
		ns.String = string(v)
	default:
		ns.String = fmt.Sprintf("%v", v)
	}
	return nil
}

// Value implements the driver.Valuer interface.
func (ns NullString) Value() (driver.Value, error) {
	if !ns.Valid {
		return nil, nil
	}
	return ns.String, nil
}

// NullInt64 represents a nullable int64
type NullInt64 struct {
	Int64 int64
	Valid bool
}

// Scan implements the Scanner interface
func (ni *NullInt64) Scan(value interface{}) error {
	if value == nil {
		ni.Int64, ni.Valid = 0, false
		return nil
	}
	ni.Valid = true
	switch v := value.(type) {
	case int64:
		ni.Int64 = v
	case int:
		ni.Int64 = int64(v)
	case float64:
		// MaxInt64 rounds up to 2^63 as a float, so the upper bound is exclusive.
		if math.Trunc(v) != v || v < -0x1p63 || v >= 0x1p63 {
			return fmt.Errorf("cannot scan float64 %v into NullInt64: not a representable integer", v)
		}
		ni.Int64 = int64(v)
	case string:
		var err error
		ni.Int64, err = strconv.ParseInt(v, 10, 64)
		return err
	case []byte:
		return ni.Scan(string(v))
	default:
		return fmt.Errorf("cannot scan %T into NullInt64", value)
	}
	return nil
}

// Value implements the driver Valuer interface
func (ni NullInt64) Value() (driver.Value, error) {
	if !ni.Valid {
		return nil, nil
	}
	return ni.Int64, nil
}

// NullTime represents a nullable time
type NullTime struct {
	Time  time.Time
	Valid bool
}

// Scan implements the Scanner interface
func (nt *NullTime) Scan(value interface{}) error {
	if value == nil {
		nt.Time, nt.Valid = time.Time{}, false
		return nil
	}
	nt.Valid = true
	switch v := value.(type) {
	case time.Time:
		nt.Time = v
	case string:
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999",
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if t, err := time.Parse(layout, v); err == nil {
				nt.Time = t
				return nil
			}
		}
		return fmt.Errorf("cannot parse time %q into NullTime", v)
	case []byte:
		return nt.Scan(string(v))
	default:
		return fmt.Errorf("cannot scan %T into NullTime", value)
	}
	return nil
}

// Value implements the driver.Valuer interface.
func (nt NullTime) Value() (driver.Value, error) {
	if !nt.Valid {
		return nil, nil
	}
	return nt.Time, nil
}

// JSON represents a JSON value. Scan preserves numeric tokens as json.Number.
type JSON struct {
	Data  interface{}
	Valid bool
}

// Scan implements the Scanner interface
func (j *JSON) Scan(value interface{}) error {
	if value == nil {
		j.Data, j.Valid = nil, false
		return nil
	}

	*j = JSON{}
	var data []byte
	switch v := value.(type) {
	case string:
		data = []byte(v)
	case []byte:
		data = v
	default:
		return fmt.Errorf("cannot scan %T into JSON", value)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("unexpected trailing data after JSON value")
	}
	j.Data, j.Valid = decoded, true
	return nil
}

// Value implements the driver Valuer interface
func (j JSON) Value() (driver.Value, error) {
	if !j.Valid {
		return nil, nil
	}
	return json.Marshal(j.Data)
}

// Connection pool management

// Pool represents a connection pool
type Pool struct {
	mu sync.Mutex
}

// PooledConn represents a pooled connection
type PooledConn struct {
	db       *DB
	pool     *Pool
	lastUsed time.Time
	inUse    bool
}

// Conn returns the underlying database connection
func (pc *PooledConn) Conn() *DB {
	return pc.db
}

// Release returns the connection to the pool
func (pc *PooledConn) Release() {
	pc.pool.mu.Lock()
	defer pc.pool.mu.Unlock()
	pc.inUse = false
	pc.lastUsed = time.Now()
}

// Helper type for transaction isolation levels
type IsolationLevel int

const (
	LevelDefault IsolationLevel = iota
	LevelReadUncommitted
	LevelReadCommitted
	LevelWriteCommitted
	LevelRepeatableRead
	LevelSnapshot
	LevelSerializable
	LevelLinearizable
)

// String returns the isolation level as a string
func (i IsolationLevel) String() string {
	switch i {
	case LevelReadUncommitted:
		return "READ UNCOMMITTED"
	case LevelReadCommitted:
		return "READ COMMITTED"
	case LevelWriteCommitted:
		return "WRITE COMMITTED"
	case LevelRepeatableRead:
		return "REPEATABLE READ"
	case LevelSnapshot:
		return "SNAPSHOT"
	case LevelSerializable:
		return "SERIALIZABLE"
	case LevelLinearizable:
		return "LINEARIZABLE"
	default:
		return ""
	}
}

// ErrConnBusy is returned when the connection pool is exhausted
var ErrConnBusy = errors.New("connection pool exhausted")

// ErrConnClosed is returned when operating on a closed connection
var ErrConnClosed = errors.New("connection is closed")

// ErrTxDone is returned when operating on a completed transaction
var ErrTxDone = errors.New("transaction already completed")

// Logger interface for custom logging
type Logger interface {
	Debug(msg string, args ...interface{})
	Info(msg string, args ...interface{})
	Warn(msg string, args ...interface{})
	Error(msg string, args ...interface{})
}
