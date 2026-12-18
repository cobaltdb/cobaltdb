package engine

import (
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/audit"
	"github.com/cobaltdb/cobaltdb/pkg/logger"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// CoreStorage contains the fundamental storage engine parameters.
type CoreStorage struct {
	PageSize             int            // Database page size (must match storage.PageSize)
	CacheSize            int            // Number of cached pages
	InMemory             bool           // Run fully in-memory without persisting
	ReadOnly             bool           // Open existing database strictly read-only (refuses writes and skips disk flushes)
	RecoverMaxLSN        uint64         // Optional PITR cap: during open, replay committed WAL records only up to this LSN (0 = all)
	RecoverUntilTime     time.Time      // Optional wall-clock PITR cap: replay committed WAL records only up to this UTC timestamp (zero = all)
	WALArchiveDir        string         // Optional directory where checkpoints atomically archive retired WAL segments before truncation
	RecoverWALArchiveDir string         // Optional directory of archived WAL segments to replay in LSN order before the active WAL during PITR open
	WALEnabled           *bool          // Enable write-ahead logging (nil = default: true for disk)
	SyncMode             SyncMode       // Durability vs performance trade-off
	Logger               *logger.Logger // Optional custom logger (nil = default)
}

// ConnectionPool governs how concurrent database connections are managed.
type ConnectionPool struct {
	MaxConnections    int           // Maximum concurrent connections (0 = unlimited)
	ConnectionTimeout time.Duration // Timeout for acquiring a connection
	QueryTimeout      time.Duration // Default statement timeout for calls without a deadline (0 = default, 60 s; negative = none)
	// MaxTransactionWriteBytes bounds the writes one transaction may buffer
	// before COMMIT (they are held in memory). 0 = default (512 MiB),
	// negative = unlimited. Exceeding it fails the statement with
	// catalog.ErrTransactionTooLarge.
	MaxTransactionWriteBytes int64
	// MaxIntermediateRows bounds the rows one join step of a query may
	// materialize (joined rows are held in memory; about 200 bytes each).
	// 0 = default (10,000,000), negative = unlimited. Exceeding it fails
	// the query with catalog.ErrQueryTooLarge.
	MaxIntermediateRows int64
}

// defaultMaxIntermediateRows is the per-join-step row limit used when
// ConnectionPool.MaxIntermediateRows is 0.
const defaultMaxIntermediateRows = 10_000_000

func (o *Options) maxIntermediateRows() int64 {
	switch n := o.ConnectionPool.MaxIntermediateRows; {
	case n == 0:
		return defaultMaxIntermediateRows
	case n < 0:
		return 0
	default:
		return n
	}
}

// defaultMaxTransactionWriteBytes is the per-transaction buffered-write
// limit used when ConnectionPool.MaxTransactionWriteBytes is 0.
const defaultMaxTransactionWriteBytes = 512 << 20

func (o *Options) maxTransactionWriteBytes() int64 {
	switch n := o.ConnectionPool.MaxTransactionWriteBytes; {
	case n == 0:
		return defaultMaxTransactionWriteBytes
	case n < 0:
		return 0
	default:
		return n
	}
}

// Security governs encryption, auditing, and access control settings.
type Security struct {
	EncryptionKey    []byte                    // Encryption key for data at rest (nil = no encryption)
	EncryptionConfig *storage.EncryptionConfig // Detailed encryption configuration
	AuditConfig      *audit.Config             // Audit logging configuration (nil = disabled)
	EnableRLS        bool                      // Enable Row-Level Security by default
	MaxStmtCacheSize int                       // Maximum cached prepared statements (default: 1000)
	StrictSQLParsing bool                      // Reject trailing tokens after a parsed statement
	// FDWAllowedDirs lists the directories the built-in csv foreign data
	// wrapper may read from (like MySQL's secure_file_priv). Empty disables
	// csv file access, so SQL clients cannot read arbitrary server files.
	FDWAllowedDirs []string
}

// QueryCacheConfig governs the query result cache.
type QueryCacheConfig struct {
	EnableQueryCache bool          // Enable query result caching
	QueryCacheSize   int64         // Max query cache size in bytes (default: 64MB)
	QueryCacheTTL    time.Duration // Query cache TTL (default: 5m)
}

// ReplicationConfig governs the replication subsystem.
type ReplicationConfig struct {
	Role          string // "master", "slave", or "" (disabled)
	ListenAddr    string // Master listen address for slaves to connect to
	MasterAddr    string // Slave: master address to connect to
	Mode          string // "async", "sync", or "full_sync"
	AuthToken     string // Authentication token for replication
	SSLCert       string // TLS certificate: server certificate on master, optional client certificate on slave
	SSLKey        string // Private key matching SSLCert
	SSLCA         string // Client CA on master (mTLS), server root CA on slave
	SSLServerName string // Optional slave certificate name override
	StateFile     string // Slave resume state file path

	// SyncTimeout bounds how long a sync/full_sync master write waits for
	// slave acknowledgements after commit (default 5s).
	SyncTimeout time.Duration
	// SyncStrict controls "sync" mode timeout behavior: when true the write
	// returns an error if no slave acknowledged within SyncTimeout; when
	// false (default) the write degrades to async with a logged warning.
	// "full_sync" mode always returns an error on timeout.
	SyncStrict bool
}

// BackupConfig governs backup creation and retention.
type BackupConfig struct {
	Dir              string        // Backup directory path
	Retention        time.Duration // Backup retention period
	MaxBackups       int           // Maximum number of backups to retain
	CompressionLevel int           // Compression level (0-9, 0=disabled)
	Encrypt          bool          // Encrypt backup artifacts and WAL copies with AES-256-GCM
	KeyFile          string        // Path to 256-bit backup encryption key file (required when Encrypt=true)
	// Interval, when > 0, takes a full hot backup (CreateBackup) on this
	// interval through the job scheduler; Retention and MaxBackups prune old
	// ones. Disk databases only.
	Interval time.Duration
}

// SlowQueryLogConfig governs slow query logging.
type SlowQueryLogConfig struct {
	EnableSlowQueryLog bool          // Enable slow query logging
	Threshold          time.Duration // Threshold for slow queries (default: 1s)
	MaxEntries         int           // Max in-memory entries (default: 1000)
	LogFile            string        // Log file path (empty = memory only)
}

// PlanCacheConfig governs the query plan cache.
type PlanCacheConfig struct {
	EnablePlanCache bool  // Enable query plan caching
	Size            int64 // Max plan cache size in bytes (default: 32MB)
	MaxEntries      int   // Max number of cached plans (default: 1000)
}

// MaintenanceConfig governs auto-vacuum and checkpoint settings.
type MaintenanceConfig struct {
	EnableAutoVacuum    bool          // Enable automatic VACUUM (default: true for disk)
	AutoVacuumInterval  time.Duration // Interval between auto-vacuum checks (default: 1m)
	AutoVacuumThreshold float64       // Dead tuple ratio to trigger vacuum (default: 0.2 = 20%)
	// AutoVacuumRetention is the minimum age of a soft-deleted row before
	// AutoVacuum physically removes it. Set to 0 to disable temporal retention
	// protection (removes all dead rows). Default: 0 (disabled — this is the
	// pre-fix behavior; set to a duration like 1*time.Hour to protect recent
	// history needed by AS OF SYSTEM TIME queries).
	AutoVacuumRetention  time.Duration
	EnableAutoCheckpoint bool          // Enable automatic WAL checkpoint (default: true for disk)
	CheckpointInterval   time.Duration // Interval between checkpoints (default: 5m)
	// CheckpointWALBytes also checkpoints when the WAL file grows past this
	// size (checked every 15 seconds; default 256 MiB, negative disables),
	// so heavy writes cannot grow it without bound between checkpoints.
	CheckpointWALBytes int64
}

// SchedulerConfig governs the background job scheduler.
type SchedulerConfig struct {
	EnableScheduler bool          // Enable job scheduler (default: true for disk)
	AnalyzeInterval time.Duration // Interval for automatic ANALYZE (default: 1h)
	Workers         int           // Number of scheduler workers (default: 2)
	TickInterval    time.Duration // Dispatcher resolution (default: 1s)
}

// PageCompressionConfig holds page-level compression settings.
type PageCompressionConfig struct {
	Config *storage.CompressionConfig // nil = disabled
}

// ParallelQueryConfig governs parallel query execution.
type ParallelQueryConfig struct {
	Workers   int // Number of parallel query workers (0 = disabled, default: NumCPU)
	Threshold int // Min rows to trigger parallel execution (default: 1000)
}

// Options contains database configuration options
type Options struct {
	CoreStorage
	ConnectionPool
	Security

	// DefaultCollation is the collation of tables created without a
	// COLLATE or CHARSET option ("" = utf8mb4_bin, byte-wise). Set it to
	// a case-insensitive one (utf8mb4_0900_ai_ci) for MySQL's default
	// string comparison, e.g. for tables created by ORMs.
	DefaultCollation string

	// DefaultTimeZone is the zone a session's time_zone SYSTEM stands for
	// (MySQL's --default-time-zone): "" or "UTC", an offset ("+03:00") or a
	// zone name ("Europe/Istanbul"). NOW() and CURRENT_TIMESTAMP read it.
	DefaultTimeZone string

	// Deprecated: use CoreStorage.InMemory.
	InMemory bool
	// Deprecated: use CoreStorage.PageSize.
	PageSize int
	// Deprecated: use CoreStorage.CacheSize.
	CacheSize int
	// Deprecated: use CoreStorage.WALEnabled.
	WALEnabled *bool
	// Deprecated: use CoreStorage.SyncMode.
	SyncMode SyncMode
	// Deprecated: use CoreStorage.Logger.
	Logger *logger.Logger
	// Deprecated: use ConnectionPool.MaxConnections.
	MaxConnections int
	// Deprecated: use ConnectionPool.ConnectionTimeout.
	ConnectionTimeout time.Duration
	// Deprecated: use ConnectionPool.QueryTimeout.
	QueryTimeout time.Duration
	// Deprecated: use Security.EncryptionKey.
	EncryptionKey []byte
	// Deprecated: use Security.EncryptionConfig.
	EncryptionConfig *storage.EncryptionConfig
	// Deprecated: use Security.EnableRLS.
	EnableRLS bool
	// Deprecated: use Security.AuditConfig.
	AuditConfig *audit.Config
	// Deprecated: use Security.MaxStmtCacheSize.
	MaxStmtCacheSize int
	// Deprecated: use Security.StrictSQLParsing.
	StrictSQLParsing bool
	// Deprecated: use QueryCache.EnableQueryCache.
	EnableQueryCache bool
	// Deprecated: use QueryCache.QueryCacheSize.
	QueryCacheSize int64
	// Deprecated: use QueryCache.QueryCacheTTL.
	QueryCacheTTL time.Duration
	// Deprecated: use Replication.Role.
	ReplicationRole string
	// Deprecated: use Replication.ListenAddr.
	ReplicationListenAddr string
	// Deprecated: use Replication.MasterAddr.
	ReplicationMasterAddr string
	// Deprecated: use Replication.Mode.
	ReplicationMode string
	// Deprecated: use Replication.AuthToken.
	ReplicationAuthToken string
	// Deprecated: use Replication.SSLCert.
	ReplicationSSLCert string
	// Deprecated: use Replication.SSLKey.
	ReplicationSSLKey string
	// Deprecated: use Replication.SSLCA.
	ReplicationSSLCA string
	// Deprecated: use Replication.SSLServerName.
	ReplicationSSLServerName string
	// Deprecated: use Replication.StateFile.
	ReplicationStateFile string
	// Deprecated: use Backup.Dir.
	BackupDir string
	// Deprecated: use Backup.Retention.
	BackupRetention time.Duration
	// Deprecated: use Backup.MaxBackups.
	MaxBackups int
	// Deprecated: use Backup.CompressionLevel.
	BackupCompressionLevel int
	// Deprecated: use SlowQueryLog.EnableSlowQueryLog.
	EnableSlowQueryLog bool
	// Deprecated: use SlowQueryLog.Threshold.
	SlowQueryThreshold time.Duration
	// Deprecated: use SlowQueryLog.MaxEntries.
	SlowQueryMaxEntries int
	// Deprecated: use SlowQueryLog.LogFile.
	SlowQueryLogFile string
	// Deprecated: use PlanCache.EnablePlanCache.
	EnablePlanCache bool
	// Deprecated: use PlanCache.Size.
	PlanCacheSize int64
	// Deprecated: use PlanCache.MaxEntries.
	PlanCacheEntries int
	// Deprecated: use Maintenance.EnableAutoVacuum.
	EnableAutoVacuum bool
	// Deprecated: use Scheduler.EnableScheduler.
	EnableScheduler bool
	// Deprecated: use PageCompression.Config.
	CompressionConfig *storage.CompressionConfig

	QueryCache      QueryCacheConfig
	Replication     ReplicationConfig
	Backup          BackupConfig
	SlowQueryLog    SlowQueryLogConfig
	PlanCache       PlanCacheConfig
	Maintenance     MaintenanceConfig
	Scheduler       SchedulerConfig
	PageCompression PageCompressionConfig
	ParallelQuery   ParallelQueryConfig
}

// SyncMode controls when data is synced to disk.
type SyncMode int

// SyncNormal is the zero value so an unset SyncMode means the default.
// SyncOff used to be the zero value, which made it impossible to select:
// option normalization treated 0 as "unset" and replaced it with SyncNormal.
const (
	SyncNormal SyncMode = iota
	SyncFull
	SyncOff
)
