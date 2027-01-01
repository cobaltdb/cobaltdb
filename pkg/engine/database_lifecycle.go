package engine

import (
	"compress/gzip"
	"context"
	"crypto/cipher"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/advisor"
	"github.com/cobaltdb/cobaltdb/pkg/audit"
	"github.com/cobaltdb/cobaltdb/pkg/backup"
	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/logger"
	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/optimizer"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
	"github.com/cobaltdb/cobaltdb/pkg/scheduler"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

func DefaultOptions() *Options {
	return &Options{
		CoreStorage: CoreStorage{
			PageSize: storage.PageSize,
			// The buffer pool: 4 KiB pages (128 MiB, InnoDB's default). Paged
			// trees keep only these pages in memory; in-memory trees use the
			// pool for flushes only, and it fills only as far as it is used.
			CacheSize:  32768,
			InMemory:   false,
			WALEnabled: BoolPtr(true),
			SyncMode:   SyncNormal,
			Logger:     logger.Default(),
		},
		ConnectionPool: ConnectionPool{
			MaxConnections:    100,
			ConnectionTimeout: 30 * time.Second,
			QueryTimeout:      60 * time.Second,
		},
		Security: Security{
			MaxStmtCacheSize: 1000,
		},
		Maintenance: MaintenanceConfig{
			EnableAutoVacuum:     true,
			AutoVacuumInterval:   1 * time.Minute,
			AutoVacuumThreshold:  0.2,
			EnableAutoCheckpoint: true,
			CheckpointInterval:   5 * time.Minute,
		},
		Scheduler: SchedulerConfig{
			EnableScheduler: true,
			AnalyzeInterval: 1 * time.Hour,
			Workers:         2,
		},
		ParallelQuery: ParallelQueryConfig{
			Workers:   runtime.NumCPU(),
			Threshold: 1000,
		},
	}
}

// EmbeddedOptions returns a lightweight configuration tailored for in-process
// embedded Go applications: modest 8 MiB buffer pool (2048 pages), WAL
// durability enabled, and background maintenance scheduler disabled so opening
// an embedded database stays fast and low-footprint.
func EmbeddedOptions() *Options {
	opts := DefaultOptions()
	opts.CoreStorage.CacheSize = 2048 // 8 MiB
	opts.Maintenance.EnableAutoVacuum = false
	opts.Maintenance.EnableAutoCheckpoint = false
	opts.Scheduler.EnableScheduler = false
	return opts
}

func normalizeOptions(opts *Options) *Options {
	defaults := DefaultOptions()
	if opts == nil {
		return defaults
	}

	normalized := *opts
	if normalized.InMemory {
		normalized.CoreStorage.InMemory = true
	}
	// A deprecated flat field set over DefaultOptions() meets the nested
	// field's default value, not zero: it counts as set there too
	// (opts := DefaultOptions(); opts.CacheSize = n used to be ignored).
	if normalized.PageSize > 0 && (normalized.CoreStorage.PageSize == 0 || normalized.CoreStorage.PageSize == defaults.CoreStorage.PageSize) {
		normalized.CoreStorage.PageSize = normalized.PageSize
	}
	if normalized.CacheSize > 0 && (normalized.CoreStorage.CacheSize == 0 || normalized.CoreStorage.CacheSize == defaults.CoreStorage.CacheSize) {
		normalized.CoreStorage.CacheSize = normalized.CacheSize
	}
	if normalized.WALEnabled != nil && (normalized.CoreStorage.WALEnabled == nil || *normalized.CoreStorage.WALEnabled == *defaults.CoreStorage.WALEnabled) {
		normalized.CoreStorage.WALEnabled = cloneBoolPtr(normalized.WALEnabled)
	}
	if normalized.SyncMode != 0 && normalized.CoreStorage.SyncMode == 0 {
		normalized.CoreStorage.SyncMode = normalized.SyncMode
	}
	if normalized.Logger != nil && normalized.CoreStorage.Logger == nil {
		normalized.CoreStorage.Logger = normalized.Logger
	}
	if normalized.MaxConnections > 0 && (normalized.ConnectionPool.MaxConnections == 0 || normalized.ConnectionPool.MaxConnections == defaults.ConnectionPool.MaxConnections) {
		normalized.ConnectionPool.MaxConnections = normalized.MaxConnections
	}
	if normalized.ConnectionTimeout > 0 && (normalized.ConnectionPool.ConnectionTimeout == 0 || normalized.ConnectionPool.ConnectionTimeout == defaults.ConnectionPool.ConnectionTimeout) {
		normalized.ConnectionPool.ConnectionTimeout = normalized.ConnectionTimeout
	}
	if normalized.QueryTimeout > 0 && (normalized.ConnectionPool.QueryTimeout == 0 || normalized.ConnectionPool.QueryTimeout == defaults.ConnectionPool.QueryTimeout) {
		normalized.ConnectionPool.QueryTimeout = normalized.QueryTimeout
	}
	if len(normalized.EncryptionKey) > 0 && len(normalized.Security.EncryptionKey) == 0 {
		normalized.Security.EncryptionKey = append([]byte(nil), normalized.EncryptionKey...)
	}
	if normalized.EncryptionConfig != nil && normalized.Security.EncryptionConfig == nil {
		normalized.Security.EncryptionConfig = normalized.EncryptionConfig
	}
	if normalized.EnableRLS {
		normalized.Security.EnableRLS = true
	}
	if normalized.AuditConfig != nil && normalized.Security.AuditConfig == nil {
		normalized.Security.AuditConfig = normalized.AuditConfig
	}
	if normalized.MaxStmtCacheSize > 0 && (normalized.Security.MaxStmtCacheSize == 0 || normalized.Security.MaxStmtCacheSize == defaults.Security.MaxStmtCacheSize) {
		normalized.Security.MaxStmtCacheSize = normalized.MaxStmtCacheSize
	}
	if normalized.StrictSQLParsing {
		normalized.Security.StrictSQLParsing = true
	}
	if normalized.EnableQueryCache {
		normalized.QueryCache.EnableQueryCache = true
	}
	if normalized.QueryCacheSize > 0 && normalized.QueryCache.QueryCacheSize == 0 {
		normalized.QueryCache.QueryCacheSize = normalized.QueryCacheSize
	}
	if normalized.QueryCacheTTL > 0 && normalized.QueryCache.QueryCacheTTL == 0 {
		normalized.QueryCache.QueryCacheTTL = normalized.QueryCacheTTL
	}
	if normalized.ReplicationRole != "" && normalized.Replication.Role == "" {
		normalized.Replication.Role = normalized.ReplicationRole
	}
	if normalized.ReplicationListenAddr != "" && normalized.Replication.ListenAddr == "" {
		normalized.Replication.ListenAddr = normalized.ReplicationListenAddr
	}
	if normalized.ReplicationMasterAddr != "" && normalized.Replication.MasterAddr == "" {
		normalized.Replication.MasterAddr = normalized.ReplicationMasterAddr
	}
	if normalized.ReplicationMode != "" && normalized.Replication.Mode == "" {
		normalized.Replication.Mode = normalized.ReplicationMode
	}
	if normalized.ReplicationAuthToken != "" && normalized.Replication.AuthToken == "" {
		normalized.Replication.AuthToken = normalized.ReplicationAuthToken
	}
	if normalized.ReplicationSSLCert != "" && normalized.Replication.SSLCert == "" {
		normalized.Replication.SSLCert = normalized.ReplicationSSLCert
	}
	if normalized.ReplicationSSLKey != "" && normalized.Replication.SSLKey == "" {
		normalized.Replication.SSLKey = normalized.ReplicationSSLKey
	}
	if normalized.ReplicationSSLCA != "" && normalized.Replication.SSLCA == "" {
		normalized.Replication.SSLCA = normalized.ReplicationSSLCA
	}
	if normalized.ReplicationSSLServerName != "" && normalized.Replication.SSLServerName == "" {
		normalized.Replication.SSLServerName = normalized.ReplicationSSLServerName
	}
	if normalized.ReplicationStateFile != "" && normalized.Replication.StateFile == "" {
		normalized.Replication.StateFile = normalized.ReplicationStateFile
	}
	if normalized.BackupDir != "" && normalized.Backup.Dir == "" {
		normalized.Backup.Dir = normalized.BackupDir
	}
	if normalized.BackupRetention > 0 && normalized.Backup.Retention == 0 {
		normalized.Backup.Retention = normalized.BackupRetention
	}
	if normalized.MaxBackups > 0 && normalized.Backup.MaxBackups == 0 {
		normalized.Backup.MaxBackups = normalized.MaxBackups
	}
	if normalized.BackupCompressionLevel > 0 && normalized.Backup.CompressionLevel == 0 {
		normalized.Backup.CompressionLevel = normalized.BackupCompressionLevel
	}
	if normalized.EnableSlowQueryLog {
		normalized.SlowQueryLog.EnableSlowQueryLog = true
	}
	if normalized.SlowQueryThreshold > 0 && normalized.SlowQueryLog.Threshold == 0 {
		normalized.SlowQueryLog.Threshold = normalized.SlowQueryThreshold
	}
	if normalized.SlowQueryMaxEntries > 0 && normalized.SlowQueryLog.MaxEntries == 0 {
		normalized.SlowQueryLog.MaxEntries = normalized.SlowQueryMaxEntries
	}
	if normalized.SlowQueryLogFile != "" && normalized.SlowQueryLog.LogFile == "" {
		normalized.SlowQueryLog.LogFile = normalized.SlowQueryLogFile
	}
	if normalized.EnablePlanCache {
		normalized.PlanCache.EnablePlanCache = true
	}
	if normalized.PlanCacheSize > 0 && normalized.PlanCache.Size == 0 {
		normalized.PlanCache.Size = normalized.PlanCacheSize
	}
	if normalized.PlanCacheEntries > 0 && normalized.PlanCache.MaxEntries == 0 {
		normalized.PlanCache.MaxEntries = normalized.PlanCacheEntries
	}
	if normalized.EnableAutoVacuum {
		normalized.Maintenance.EnableAutoVacuum = true
	}
	if normalized.EnableScheduler {
		normalized.Scheduler.EnableScheduler = true
	}
	if normalized.CompressionConfig != nil && normalized.PageCompression.Config == nil {
		normalized.PageCompression.Config = normalized.CompressionConfig
	}
	if normalized.CoreStorage.PageSize == 0 {
		normalized.CoreStorage.PageSize = defaults.CoreStorage.PageSize
	}
	if normalized.CoreStorage.CacheSize == 0 {
		normalized.CoreStorage.CacheSize = defaults.CoreStorage.CacheSize
	}
	if normalized.CoreStorage.WALEnabled == nil {
		normalized.CoreStorage.WALEnabled = cloneBoolPtr(defaults.CoreStorage.WALEnabled)
	} else {
		normalized.CoreStorage.WALEnabled = cloneBoolPtr(normalized.CoreStorage.WALEnabled)
	}
	if normalized.CoreStorage.SyncMode == 0 {
		normalized.CoreStorage.SyncMode = defaults.CoreStorage.SyncMode
	}
	if normalized.CoreStorage.Logger == nil {
		normalized.CoreStorage.Logger = defaults.CoreStorage.Logger
	}
	if normalized.ConnectionPool.MaxConnections == 0 {
		normalized.ConnectionPool.MaxConnections = defaults.ConnectionPool.MaxConnections
	}
	if normalized.ConnectionPool.ConnectionTimeout == 0 {
		normalized.ConnectionPool.ConnectionTimeout = defaults.ConnectionPool.ConnectionTimeout
	}
	if normalized.ConnectionPool.QueryTimeout == 0 {
		normalized.ConnectionPool.QueryTimeout = defaults.ConnectionPool.QueryTimeout
	}
	if normalized.Security.MaxStmtCacheSize == 0 {
		normalized.Security.MaxStmtCacheSize = defaults.Security.MaxStmtCacheSize
	}
	if normalized.Maintenance.AutoVacuumInterval == 0 {
		normalized.Maintenance.AutoVacuumInterval = defaults.Maintenance.AutoVacuumInterval
	}
	if normalized.Maintenance.AutoVacuumThreshold == 0 {
		normalized.Maintenance.AutoVacuumThreshold = defaults.Maintenance.AutoVacuumThreshold
	}
	if normalized.Maintenance.CheckpointInterval == 0 {
		normalized.Maintenance.CheckpointInterval = defaults.Maintenance.CheckpointInterval
	}
	if normalized.Scheduler.AnalyzeInterval == 0 {
		normalized.Scheduler.AnalyzeInterval = defaults.Scheduler.AnalyzeInterval
	}
	if normalized.Scheduler.Workers == 0 {
		normalized.Scheduler.Workers = defaults.Scheduler.Workers
	}
	if !normalized.Scheduler.EnableScheduler && normalized.Scheduler.TickInterval > 0 {
		normalized.Scheduler.EnableScheduler = true
	}
	if normalized.ParallelQuery.Workers == 0 {
		normalized.ParallelQuery.Workers = defaults.ParallelQuery.Workers
	}
	if normalized.ParallelQuery.Threshold == 0 {
		normalized.ParallelQuery.Threshold = defaults.ParallelQuery.Threshold
	}
	if len(normalized.Security.EncryptionKey) > 0 {
		normalized.Security.EncryptionKey = append([]byte(nil), normalized.Security.EncryptionKey...)
	}
	if normalized.Security.EncryptionConfig != nil {
		encConfig := *normalized.Security.EncryptionConfig
		if len(encConfig.Key) > 0 {
			encConfig.Key = append([]byte(nil), encConfig.Key...)
		}
		if len(encConfig.Salt) > 0 {
			encConfig.Salt = append([]byte(nil), encConfig.Salt...)
		}
		normalized.Security.EncryptionConfig = &encConfig
	}
	if normalized.Security.AuditConfig != nil {
		auditConfig := *normalized.Security.AuditConfig
		if len(auditConfig.Events) > 0 {
			auditConfig.Events = append([]audit.EventType(nil), auditConfig.Events...)
		}
		if len(auditConfig.SensitiveFields) > 0 {
			auditConfig.SensitiveFields = append([]string(nil), auditConfig.SensitiveFields...)
		}
		if len(auditConfig.EncryptionKey) > 0 {
			auditConfig.EncryptionKey = append([]byte(nil), auditConfig.EncryptionKey...)
		}
		normalized.Security.AuditConfig = &auditConfig
	}
	if normalized.PageCompression.Config != nil {
		compressionConfig := *normalized.PageCompression.Config
		normalized.PageCompression.Config = &compressionConfig
	}
	return &normalized
}

func cloneBoolPtr(value *bool) *bool {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

// Open opens or creates a database at the given path

func Open(path string, opts *Options) (*DB, error) {
	opts = normalizeOptions(opts)
	if err := validateOptions(opts); err != nil {
		return nil, err
	}

	// Setup logger
	log := opts.CoreStorage.Logger
	if log == nil {
		log = logger.Default()
	}
	log = log.WithComponent("engine")

	var backend storage.Backend
	var err error

	if opts.CoreStorage.InMemory || path == ":memory:" {
		log.Infof("Opening in-memory database")
		if !strings.HasSuffix(os.Args[0], ".test") {
			log.Warnf("In-memory database: ALL DATA WILL BE LOST when the process exits. This mode is intended for development and testing only.")
		}
		backend = storage.NewMemory()
	} else {
		log.Infof("Opening database at %s", path)
		if opts.CoreStorage.ReadOnly {
			info, statErr := os.Stat(path)
			if statErr != nil {
				return nil, fmt.Errorf("%w: %w", ErrReadOnlyDatabase, statErr)
			}
			if info.Size() == 0 {
				return nil, fmt.Errorf("%w: database file %s is empty", ErrReadOnlyDatabase, path)
			}
			backend, err = storage.OpenDiskReadOnly(path)
		} else {
			if err := prepareDatabaseParentDir(path); err != nil {
				return nil, err
			}
			backend, err = storage.OpenDisk(path)
		}
		if err != nil {
			log.Errorf("Failed to open database: %v", err)
			return nil, fmt.Errorf("failed to open database: %w", err)
		}

		// Encryption-at-rest and page compression are mutually incompatible: the
		// compressed backend issues sub-page (8-byte header + payload) writes,
		// while the encrypted backend requires full, page-aligned I/O and rejects
		// them. Enabling both would silently fail on the first compressible page.
		// Reject the combination up front with a clear error.
		encryptionEnabled := (opts.Security.EncryptionConfig != nil && opts.Security.EncryptionConfig.Enabled) ||
			len(opts.Security.EncryptionKey) > 0
		compressionEnabled := opts.PageCompression.Config != nil && opts.PageCompression.Config.Enabled
		if encryptionEnabled && compressionEnabled {
			cerr := backend.Close()
			return nil, errors.Join(
				fmt.Errorf("encryption at rest and page compression cannot be enabled together (the compressed backend issues sub-page writes that the encrypted backend rejects)"),
				cerr,
			)
		}

		// Wrap with encryption if encryption key is provided
		if opts.Security.EncryptionConfig != nil && opts.Security.EncryptionConfig.Enabled {
			log.Infof("Enabling encryption at rest")
			// Try to load existing salt for key derivation consistency
			if len(opts.Security.EncryptionConfig.Salt) == 0 && path != ":memory:" {
				loadFn := storage.LoadSalt
				if opts.CoreStorage.ReadOnly {
					loadFn = storage.LoadSaltReadOnly
				}
				if salt, loadErr := loadFn(path); loadErr == nil && salt != nil {
					opts.Security.EncryptionConfig.Salt = salt
				}
			}
			wrapped, err := storage.NewEncryptedBackend(backend, opts.Security.EncryptionConfig)
			if err != nil {
				err = errors.Join(err, backend.Close())
				return nil, fmt.Errorf("failed to setup encryption: %w", err)
			}
			backend = wrapped
			// Persist salt for future opens (never write in ReadOnly mode)
			if path != ":memory:" && !opts.CoreStorage.ReadOnly {
				if salt := backend.(*storage.EncryptedBackend).GetSalt(); salt != nil {
					// Without the salt the key cannot be re-derived on the next
					// open, so everything written now would be unreadable after
					// a restart. Refuse to open rather than only warn.
					if perr := storage.PersistSalt(path, salt); perr != nil {
						return nil, errors.Join(fmt.Errorf("failed to persist encryption salt: %w", perr), backend.Close())
					}
				}
			}
		} else if len(opts.Security.EncryptionKey) > 0 {
			log.Infof("Enabling encryption at rest")
			encConfig := &storage.EncryptionConfig{
				Enabled:   true,
				Key:       opts.Security.EncryptionKey,
				Algorithm: "aes-256-gcm",
				UseArgon2: true,
			}
			// Try to load existing salt for key derivation consistency
			if path != ":memory:" {
				loadFn := storage.LoadSalt
				if opts.CoreStorage.ReadOnly {
					loadFn = storage.LoadSaltReadOnly
				}
				if salt, loadErr := loadFn(path); loadErr == nil && salt != nil {
					encConfig.Salt = salt
				}
			}
			wrapped, err := storage.NewEncryptedBackend(backend, encConfig)
			if err != nil {
				err = errors.Join(err, backend.Close())
				return nil, fmt.Errorf("failed to setup encryption: %w", err)
			}
			backend = wrapped
			// Persist salt for future opens (never write in ReadOnly mode)
			if path != ":memory:" && !opts.CoreStorage.ReadOnly {
				if salt := backend.(*storage.EncryptedBackend).GetSalt(); salt != nil {
					// Without the salt the key cannot be re-derived on the next
					// open, so everything written now would be unreadable after
					// a restart. Refuse to open rather than only warn.
					if perr := storage.PersistSalt(path, salt); perr != nil {
						return nil, errors.Join(fmt.Errorf("failed to persist encryption salt: %w", perr), backend.Close())
					}
				}
			}
		}

		// Wrap with page-level compression if configured
		if opts.PageCompression.Config != nil && opts.PageCompression.Config.Enabled {
			log.Infof("Enabling page-level compression")
			wrapped, err := storage.NewCompressedBackend(backend, opts.PageCompression.Config)
			if err != nil {
				err = errors.Join(err, backend.Close())
				return nil, fmt.Errorf("failed to setup compression: %w", err)
			}
			backend = wrapped
		}
	}

	// Initialize metrics collector
	collector := metrics.NewCollector(0) // Use default interval

	systemTZ, _ := ParseTimeZone(opts.DefaultTimeZone, time.UTC) // validated above
	catalog.SetSystemTimeZone(systemTZ)                          // CONVERT_TZ's 'SYSTEM'
	db := &DB{
		systemTZ:     systemTZ,
		path:         path,
		backend:      backend,
		options:      opts,
		stmtCache:    make(map[string]*cachedStmt),
		tableLocks:   newTableLockManager(),
		stmtLRU:      newStmtLRUList(),
		metrics:      collector,
		shutdownCh:   make(chan struct{}),
		indexAdvisor: advisor.NewIndexAdvisor(),
		status:       newServerStatus(),
		digests:      newStatementDigests(),
	}
	// Implicit transactions (autocommit statements, locking reads) take
	// catalog transaction IDs from a range of their own: the transaction
	// manager numbers Tx transactions from 1, and an implicit transaction
	// sharing a Tx's ID was found by the Tx's Rollback from another
	// goroutine (BindTransactionToCurrentGoroutine matches IDs), which
	// rolled the wrong one back and left the Tx's row locks held.
	db.nextTxnID.Store(implicitTxnIDBase)

	// Initialize audit logger if configured
	if opts.Security.AuditConfig != nil && opts.Security.AuditConfig.Enabled {
		log.Infof("Initializing audit logging")
		auditLogger, err := audit.New(opts.Security.AuditConfig, log)
		if err != nil {
			err = errors.Join(err, backend.Close())
			return nil, fmt.Errorf("failed to initialize audit logger: %w", err)
		}
		db.auditLogger = auditLogger
	}

	// Initialize RLS manager if enabled
	if opts.Security.EnableRLS {
		log.Infof("Initializing row-level security")
		db.rlsManager = security.NewManager()
	}

	// Initialize connection limiter (atomic fast path; 0 = unlimited).
	if opts.ConnectionPool.MaxConnections > 0 {
		db.connLimit = int64(opts.ConnectionPool.MaxConnections)
	}

	// Start metrics collection
	go collector.Start(context.Background())

	// Initialize buffer pool
	db.pool, err = storage.NewBufferPoolWithError(opts.CoreStorage.CacheSize, backend)
	if err != nil {
		collector.Stop()
		if db.auditLogger != nil {
			err = errors.Join(err, db.auditLogger.Close())
		}
		err = errors.Join(err, backend.Close())
		return nil, fmt.Errorf("failed to initialize buffer pool: %w", err)
	}
	db.unregisterStorageStats = metrics.RegisterStorageMetricsProvider(func() metrics.StorageMetrics {
		stats := db.pool.Stats()
		return metrics.StorageMetrics{
			Capacity:      stats.Capacity,
			PageCount:     stats.PageCount,
			DirtyCount:    stats.DirtyCount,
			PinnedCount:   stats.PinnedCount,
			FreeCount:     stats.FreeCount,
			HitCount:      stats.HitCount,
			MissCount:     stats.MissCount,
			HitRatio:      stats.HitRatio,
			ReadCount:     stats.ReadCount,
			WriteCount:    stats.WriteCount,
			EvictionCount: stats.EvictionCount,
		}
	})
	db.unregisterQueryMetrics = metrics.RegisterQueryMetricsProvider(func() metrics.QueryMetrics {
		var selectScans, coveringScans, ftsPrunes, partPrunes uint64
		if db.catalog != nil {
			sc, _ := db.catalog.ScanCounts()
			if sc > 0 {
				selectScans = uint64(sc)
			}
			if cov := db.catalog.CoveringIndexScans(); cov > 0 {
				coveringScans = uint64(cov)
			}
			if fts := db.catalog.FTSIndexPrunes(); fts > 0 {
				ftsPrunes = uint64(fts)
			}
			if pp := db.catalog.PartitionPrunes(); pp > 0 {
				partPrunes = uint64(pp)
			}
		}
		return metrics.QueryMetrics{
			QueriesTotal:       db.metrics.QueryCounter.Get(),
			WritesTotal:        db.metrics.WriteCounter.Get(),
			ErrorsTotal:        db.metrics.ErrorsTotal.Get(),
			SlowQueries:        db.metrics.SlowQueries.Get(),
			CacheHits:          db.metrics.CacheHits.Get(),
			CacheMisses:        db.metrics.CacheMisses.Get(),
			ActiveConns:        db.activeConns.Load(),
			SelectScans:        selectScans,
			CoveringIndexScans: coveringScans,
			FTSIndexPrunes:     ftsPrunes,
			PartitionPrunes:    partPrunes,
		}
	})

	// Start background dirty page flusher (5s interval) for writable disk databases
	if !db.options.CoreStorage.InMemory && db.path != ":memory:" && !db.options.CoreStorage.ReadOnly {
		db.pool.StartBackgroundFlusher(5 * time.Second)
	}

	// Initialize or load database
	if err := db.initialize(); err != nil {
		collector.Stop() // Stop metrics goroutine to prevent leak
		if db.pool != nil {
			err = errors.Join(err, db.pool.Close())
		}
		if db.auditLogger != nil {
			err = errors.Join(err, db.auditLogger.Close())
		}
		if db.wal != nil {
			err = errors.Join(err, db.wal.Close())
		}
		err = errors.Join(err, backend.Close())
		return nil, err
	}

	// Note: pkg/txn's background deadlock detector goroutine is intentionally
	// NOT started here — real row-lock deadlock detection runs synchronously in
	// pkg/catalog/catalog_row_locks.go, so starting txnMgr's 100ms poller only
	// wasted CPU and lock acquisitions over an empty wait graph.

	// Start scheduler for maintenance jobs if enabled.
	// Auto-vacuum implies the scheduler must be active.
	if !db.options.CoreStorage.InMemory && db.path != ":memory:" && !db.options.CoreStorage.ReadOnly {
		if db.options.Scheduler.EnableScheduler || db.options.Maintenance.EnableAutoVacuum || db.options.Backup.Interval > 0 {
			db.startScheduler()
		}
	}

	return db, nil
}

func validateOptions(opts *Options) error {
	const maxEngineConnections = 100000

	if _, err := ParseTimeZone(opts.DefaultTimeZone, time.UTC); err != nil {
		return fmt.Errorf("default time zone: %w", err)
	}

	if opts.CoreStorage.CacheSize <= 0 {
		return fmt.Errorf("cache size must be positive: %d", opts.CoreStorage.CacheSize)
	}
	if opts.CoreStorage.PageSize != storage.PageSize {
		return fmt.Errorf("page size %d is unsupported; expected %d", opts.CoreStorage.PageSize, storage.PageSize)
	}
	if opts.ConnectionPool.MaxConnections < 0 {
		return fmt.Errorf("max connections must be non-negative: %d", opts.ConnectionPool.MaxConnections)
	}
	if opts.ConnectionPool.MaxConnections > maxEngineConnections {
		return fmt.Errorf("max connections exceeds maximum (%d): %d", maxEngineConnections, opts.ConnectionPool.MaxConnections)
	}
	if opts.ConnectionPool.ConnectionTimeout < 0 {
		return fmt.Errorf("connection timeout must be non-negative: %s", opts.ConnectionPool.ConnectionTimeout)
	}
	if opts.Security.MaxStmtCacheSize < 0 {
		return fmt.Errorf("max statement cache size must be non-negative: %d", opts.Security.MaxStmtCacheSize)
	}
	if opts.QueryCache.QueryCacheSize < 0 {
		return fmt.Errorf("query cache size must be non-negative: %d", opts.QueryCache.QueryCacheSize)
	}
	if opts.QueryCache.QueryCacheTTL < 0 {
		return fmt.Errorf("query cache TTL must be non-negative: %s", opts.QueryCache.QueryCacheTTL)
	}
	if opts.Backup.Retention < 0 {
		return fmt.Errorf("backup retention must be non-negative: %s", opts.Backup.Retention)
	}
	if opts.Backup.MaxBackups < 0 {
		return fmt.Errorf("max backups must be non-negative: %d", opts.Backup.MaxBackups)
	}
	if opts.Backup.CompressionLevel < 0 || opts.Backup.CompressionLevel > gzip.BestCompression {
		return fmt.Errorf("backup compression level must be between 0 and %d: %d", gzip.BestCompression, opts.Backup.CompressionLevel)
	}
	if opts.SlowQueryLog.Threshold < 0 {
		return fmt.Errorf("slow query threshold must be non-negative: %s", opts.SlowQueryLog.Threshold)
	}
	if opts.SlowQueryLog.MaxEntries < 0 {
		return fmt.Errorf("slow query max entries must be non-negative: %d", opts.SlowQueryLog.MaxEntries)
	}
	if opts.PlanCache.Size < 0 {
		return fmt.Errorf("plan cache size must be non-negative: %d", opts.PlanCache.Size)
	}
	if opts.PlanCache.MaxEntries < 0 {
		return fmt.Errorf("plan cache max entries must be non-negative: %d", opts.PlanCache.MaxEntries)
	}
	if opts.Maintenance.AutoVacuumInterval < 0 {
		return fmt.Errorf("auto-vacuum interval must be non-negative: %s", opts.Maintenance.AutoVacuumInterval)
	}
	if opts.Maintenance.AutoVacuumThreshold < 0 || opts.Maintenance.AutoVacuumThreshold > 1 {
		return fmt.Errorf("auto-vacuum threshold must be between 0 and 1: %v", opts.Maintenance.AutoVacuumThreshold)
	}
	if opts.Maintenance.CheckpointInterval < 0 {
		return fmt.Errorf("checkpoint interval must be non-negative: %s", opts.Maintenance.CheckpointInterval)
	}
	if opts.Scheduler.AnalyzeInterval < 0 {
		return fmt.Errorf("scheduler analyze interval must be non-negative: %s", opts.Scheduler.AnalyzeInterval)
	}
	if opts.Scheduler.Workers < 0 {
		return fmt.Errorf("scheduler workers must be non-negative: %d", opts.Scheduler.Workers)
	}
	if opts.Scheduler.TickInterval < 0 {
		return fmt.Errorf("scheduler tick interval must be non-negative: %s", opts.Scheduler.TickInterval)
	}
	if opts.ParallelQuery.Workers < 0 {
		return fmt.Errorf("parallel query workers must be non-negative: %d", opts.ParallelQuery.Workers)
	}
	if opts.ParallelQuery.Threshold < 0 {
		return fmt.Errorf("parallel query threshold must be non-negative: %d", opts.ParallelQuery.Threshold)
	}
	if err := validateReplicationOptions(opts.Replication); err != nil {
		return err
	}
	return nil
}

func validateReplicationOptions(config ReplicationConfig) error {
	if config.Role == "" {
		if config.ListenAddr != "" || config.MasterAddr != "" || config.AuthToken != "" ||
			config.SSLCert != "" || config.SSLKey != "" || config.SSLCA != "" || config.SSLServerName != "" {
			return fmt.Errorf("replication settings require role master or slave")
		}
		return nil
	}

	var role replication.Role
	switch config.Role {
	case "master":
		role = replication.RoleMaster
	case "slave":
		role = replication.RoleSlave
	default:
		return fmt.Errorf("invalid replication role %q", config.Role)
	}

	var mode replication.ReplicationMode
	switch config.Mode {
	case "", "async":
		mode = replication.ModeAsync
	case "sync":
		mode = replication.ModeSync
	case "full_sync":
		mode = replication.ModeFullSync
	default:
		return fmt.Errorf("invalid replication mode %q", config.Mode)
	}

	return replication.ValidateConfig(&replication.Config{
		Role: role, Mode: mode, ListenAddr: config.ListenAddr, MasterAddr: config.MasterAddr,
		AuthToken: config.AuthToken, SSLCert: config.SSLCert, SSLKey: config.SSLKey,
		SSLCA: config.SSLCA, SSLServerName: config.SSLServerName, StateFile: config.StateFile,
	})
}

func prepareDatabaseParentDir(path string) error {
	dir := filepath.Dir(filepath.Clean(path))
	if dir == "." || dir == "/" {
		return nil
	}
	if err := rejectDatabaseDirSymlinkPathComponents(dir); err != nil {
		return err
	}

	info, statErr := os.Lstat(dir)
	preexisting := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return fmt.Errorf("failed to stat database directory: %w", statErr)
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("database directory must not be a symlink: %s", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("database path parent must be a directory: %s", dir)
		}
	}

	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}
	if err := os.Chmod(dir, 0750); err != nil { // #nosec G302 -- directory needs execute bits for traversal; group access is intentional for database directory administration.
		return fmt.Errorf("failed to set database directory permissions: %w", err)
	}

	openedInfo, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("failed to stat database directory after create: %w", err)
	}
	if !openedInfo.IsDir() {
		return fmt.Errorf("database path parent must be a directory: %s", dir)
	}
	if preexisting && !os.SameFile(info, openedInfo) {
		return fmt.Errorf("database directory changed while opening: %s", dir)
	}

	return nil
}

func rejectDatabaseDirSymlinkPathComponents(path string) error {
	path = filepath.Clean(path)
	if path == "." || path == string(os.PathSeparator) {
		return nil
	}

	current := "."
	if filepath.IsAbs(path) {
		current = string(os.PathSeparator)
		path = strings.TrimPrefix(path, string(os.PathSeparator))
	}
	for _, part := range strings.Split(path, string(os.PathSeparator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("failed to stat database directory component: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("database directory component must not be a symlink: %s", current)
		}
	}
	return nil
}

// initialize initializes a new database or loads an existing one

func (db *DB) initialize() error {
	// Check if database exists
	if db.backend.Size() == 0 {
		if db.options.CoreStorage.ReadOnly && !db.options.CoreStorage.InMemory && db.path != ":memory:" {
			return fmt.Errorf("%w: cannot initialize empty database", ErrReadOnlyDatabase)
		}
		// Create new database
		if err := db.createNew(); err != nil {
			return err
		}
		if db.options.CoreStorage.ReadOnly && db.catalog != nil {
			db.catalog.SetServerReadOnly(true)
		}
		return nil
	}

	// Load existing database
	return db.loadExisting()
}

// createNew creates a new database

func (db *DB) createNew() error {
	// Create meta page with initial values
	metaPage := storage.NewPage(0, storage.PageTypeMeta)
	meta := storage.NewMetaPage()
	meta.Serialize(metaPage.Data)

	// Write initial meta page
	if _, err := storage.WriteFullAt(db.backend, metaPage.Data, 0); err != nil {
		return fmt.Errorf("failed to write meta page: %w", err)
	}

	// A database of paged trees keeps a registry of them and a persistent
	// free list (free_list.go, btree registry.go): opens then read the free
	// list and free only dropped trees instead of walking every tree.
	if btree.PagedTreesEnabled() && db.path != ":memory:" && !db.options.CoreStorage.InMemory {
		reg, err := btree.NewBTree(db.pool)
		if err != nil {
			return fmt.Errorf("failed to create tree registry: %w", err)
		}
		db.registry = reg
		btree.SetTreeRegistry(db.pool, reg)
		meta.RegistryID = reg.RootPageID()
		db.pool.SetFreeListPersistence(true, nil)
	}

	// Create root B+Tree for system catalog
	tree, err := btree.NewBTree(db.pool)
	if err != nil {
		return fmt.Errorf("failed to create catalog tree: %w", err)
	}
	db.rootTree = tree

	// Update meta page with actual root page ID
	meta.RootPageID = db.rootTree.RootPageID()
	db.expandMetaPageCount(meta)
	meta.Serialize(metaPage.Data)
	if _, err := storage.WriteFullAt(db.backend, metaPage.Data, 0); err != nil {
		return fmt.Errorf("failed to update meta page: %w", err)
	}

	// Initialize WAL for new databases when enabled, BEFORE creating the
	// catalog and transaction manager so they receive a non-nil WAL reference.
	if db.options.CoreStorage.WALEnabled != nil && *db.options.CoreStorage.WALEnabled && db.path != ":memory:" && db.wal == nil {
		walPath := db.path + ".wal"
		wal, err := storage.OpenWAL(walPath)
		if err != nil {
			return fmt.Errorf("failed to initialize WAL: %w", err)
		}
		db.wal = wal

		if encBackend, ok := db.backend.(*storage.EncryptedBackend); ok {
			wal.SetEncryptionCipher(encBackend.GetCipher())
		}
		if db.options.CoreStorage.WALArchiveDir != "" {
			if err := wal.SetArchiveDir(db.options.CoreStorage.WALArchiveDir); err != nil {
				return fmt.Errorf("failed to configure WAL archive directory: %w", err)
			}
		}

		db.pool.SetWAL(wal)

		switch db.options.CoreStorage.SyncMode {
		case SyncNormal:
			wal.EnableAdaptiveGroupCommit()
		case SyncOff:
			wal.EnableGroupCommit(0, 0)
		}
	}

	// Initialize catalog (shared init happens after this)
	db.catalog = catalog.New(db.rootTree, db.pool, db.wal)
	db.setScratchPrefix()
	db.catalog.SetDefaultCollation(db.options.DefaultCollation)
	// @@secure_file_priv names the directory, with MySQL's trailing slash
	// (NULL without one), scoped to this catalog instance.
	priv := ""
	if dirs := db.options.Security.FDWAllowedDirs; len(dirs) > 0 {
		if abs, err := filepath.Abs(dirs[0]); err == nil {
			priv = abs + string(filepath.Separator)
		}
	}
	db.catalog.SetSecureFilePriv(priv)
	if !db.options.CoreStorage.InMemory && db.path != "" && db.path != ":memory:" {
		if uuid, err := catalog.LoadOrCreateServerUUID(filepath.Dir(db.path), false); err == nil {
			db.catalog.SetServerUUID(uuid)
		}
	}
	db.catalog.SetStatusProvider(db.statusRows)
	db.catalog.SetDigestTables(db.digestTableRows)
	db.catalog.SetParallelOptions(db.options.ParallelQuery.Workers, db.options.ParallelQuery.Threshold)
	db.catalog.SetMaxTransactionWriteBytes(db.options.maxTransactionWriteBytes())
	db.catalog.SetMaxIntermediateRows(db.options.maxIntermediateRows())

	// Initialize common subsystems: FDW, RLS, txnMgr, query cache,
	// optimizer, replication, backup, and slow-query log.
	if err := db.initializeCommonComponents(); err != nil {
		return err
	}

	// Persist the initial catalog tree before returning. The meta page was
	// written straight to the file above, but the root tree page lived only
	// in the buffer pool until the first checkpoint or Close: a process that
	// died right after Open left a meta page pointing at a page that was never
	// written, and every later open failed with "read page 1: EOF".
	if db.path != ":memory:" && !db.options.CoreStorage.InMemory {
		if err := db.catalog.Save(); err != nil {
			return fmt.Errorf("failed to persist new database: %w", err)
		}
		if err := db.saveMetaPage(); err != nil {
			return fmt.Errorf("failed to persist new database meta page: %w", err)
		}
	}

	if err := db.backend.Sync(); err != nil {
		return err
	}
	// The new file is a consistent image: start journaling from it.
	return storage.CommitJournal(db.backend)
}

// closeCatalogSave saves the catalog during Close. Tests replace it to
// exercise the failed-save path (the WAL must then be kept).
var closeCatalogSave = func(db *DB) error { return db.catalog.Save() }

// initializeCommonComponents sets up the subsystems shared by both createNew
// and loadExisting: catalog with FDW registry, transaction manager, query
// cache, optimizer, replication manager, backup manager, and slow-query log.
// The catalog must already be assigned to db.catalog before calling this.
func (db *DB) initializeCommonComponents() error {
	// Initialize FDW registry and register built-in wrappers
	fdwRegistry := fdw.NewRegistry()
	fdwRegistry.Register("csv", func() fdw.ForeignDataWrapper {
		return fdw.NewRestrictedCSVWrapper(db.options.Security.FDWAllowedDirs)
	})
	db.catalog.SetFDWRegistry(fdwRegistry)

	// Enable RLS if configured
	if db.options.Security.EnableRLS {
		db.catalog.EnableRLS()
	}

	// Initialize transaction manager
	db.txnMgr = txn.NewManager(db.wal)
	db.catalog.SetTxnManager(db.txnMgr)
	db.catalog.EnableBufferedWrites()

	// Initialize query cache if enabled
	if db.options.QueryCache.EnableQueryCache {
		db.catalog.EnableQueryCacheWithLimits(db.options.QueryCache.QueryCacheSize, 0, db.options.QueryCache.QueryCacheTTL)
	}

	// Initialize query plan cache if enabled. This lives here (not in
	// loadExisting) so both createNew() and loadExisting() honor the config —
	// otherwise a :memory: DB or a first-time disk open (which go through
	// createNew) silently ignored PlanCache.EnablePlanCache.
	if db.options.PlanCache.EnablePlanCache {
		planCacheSize := db.options.PlanCache.Size
		if planCacheSize <= 0 {
			planCacheSize = 32 * 1024 * 1024 // 32MB default
		}
		planCacheEntries := db.options.PlanCache.MaxEntries
		if planCacheEntries <= 0 {
			planCacheEntries = 1000
		}
		db.planCache = NewQueryPlanCache(planCacheSize, planCacheEntries)
	}

	// Initialize query optimizer
	db.optimizer = optimizer.New(optimizer.DefaultConfig(), nil)

	// Initialize replication manager if configured
	if db.options.Replication.Role != "" {
		var role replication.Role
		switch db.options.Replication.Role {
		case "master":
			role = replication.RoleMaster
		case "slave":
			role = replication.RoleSlave
		default:
			role = replication.RoleStandalone
		}

		var mode replication.ReplicationMode
		switch db.options.Replication.Mode {
		case "sync":
			mode = replication.ModeSync
		case "full_sync":
			mode = replication.ModeFullSync
		default:
			mode = replication.ModeAsync
		}

		replConfig := &replication.Config{
			Role:          role,
			Mode:          mode,
			ListenAddr:    db.options.Replication.ListenAddr,
			MasterAddr:    db.options.Replication.MasterAddr,
			AuthToken:     db.options.Replication.AuthToken,
			SSLCert:       db.options.Replication.SSLCert,
			SSLKey:        db.options.Replication.SSLKey,
			SSLCA:         db.options.Replication.SSLCA,
			SSLServerName: db.options.Replication.SSLServerName,
			StateFile:     db.options.Replication.StateFile,
		}
		db.replicationMgr = replication.NewManager(replConfig)
		db.configureReplicationCallbacks()
		if role == replication.RoleSlave {
			db.catalog.SetServerReadOnly(true) // @@read_only = 1
		}
		if role == replication.RoleMaster {
			// Its own entries are numbered afresh: a position kept from
			// when it was a slave must not reach its slaves' snapshots
			// (a snapshot saves the catalog first).
			if err := db.catalog.ClearReplicationPosition(); err != nil {
				return err
			}
		}
		if role == replication.RoleMaster && db.wal != nil {
			// Row-based: a transaction's committed writes, not its text.
			db.replRowMode = true
			db.catalog.SetReplicationCapture(true)
		}
		if err := db.replicationMgr.Start(); err != nil {
			db.replicationMgr = nil
			return fmt.Errorf("failed to start replication manager: %w", err)
		}
	}

	db.initializeBackupManager()

	// Initialize slow query log
	if db.options.SlowQueryLog.EnableSlowQueryLog {
		threshold := db.options.SlowQueryLog.Threshold
		if threshold == 0 {
			threshold = 1 * time.Second
		}
		maxEntries := db.options.SlowQueryLog.MaxEntries
		if maxEntries == 0 {
			maxEntries = 1000
		}
		db.slowQueryLog = metrics.NewSlowQueryLog(true, threshold, maxEntries, db.options.SlowQueryLog.LogFile)
		db.unregisterSlowQueryLog = metrics.RegisterSlowQueryLog(db.slowQueryLog)
	}
	return nil
}

// saveMetaPage writes the current meta page to disk with updated root page ID

func (db *DB) saveMetaPage() error {
	metaPage := storage.NewPage(0, storage.PageTypeMeta)
	// Read existing meta page
	if _, err := storage.ReadFullAt(db.backend, metaPage.Data, 0); err != nil {
		return fmt.Errorf("failed to read meta page: %w", err)
	}
	var meta storage.MetaPage
	if err := meta.Deserialize(metaPage.Data); err != nil {
		return fmt.Errorf("failed to deserialize meta page: %w", err)
	}
	// Update root page ID
	meta.RootPageID = db.rootTree.RootPageID()
	db.expandMetaPageCount(&meta)
	meta.Serialize(metaPage.Data)
	if _, err := storage.WriteFullAt(db.backend, metaPage.Data, 0); err != nil {
		return fmt.Errorf("failed to write meta page: %w", err)
	}
	return nil
}

func (db *DB) expandMetaPageCount(meta *storage.MetaPage) {
	if meta == nil {
		return
	}
	if db.pool != nil {
		if allocated := db.pool.AllocatedPageCount(); allocated > meta.PageCount {
			meta.PageCount = allocated
		}
	}
	if db.rootTree != nil {
		if rootPageCount := db.rootTree.RootPageID() + 1; rootPageCount > meta.PageCount {
			meta.PageCount = rootPageCount
		}
	}
}

// loadExisting loads an existing database

func (db *DB) loadExisting() error {
	// Read meta page
	metaPage := storage.NewPage(0, storage.PageTypeMeta)
	if _, err := storage.ReadFullAt(db.backend, metaPage.Data, 0); err != nil {
		if errors.Is(err, storage.ErrDecryptionFailed) {
			// "cipher: message authentication failed" alone did not say
			// that a wrong key is the likely cause.
			return fmt.Errorf("cannot decrypt the database file: the encryption key is wrong, or the file is damaged: %w", err)
		}
		return fmt.Errorf("failed to read meta page: %w", err)
	}

	var meta storage.MetaPage
	if err := meta.Deserialize(metaPage.Data); err != nil {
		if len(db.options.Security.EncryptionKey) == 0 && db.path != ":memory:" {
			// An encrypted file opened without its key read as "page is
			// corrupted", which sends an operator to restore a backup.
			if salt := filepath.Clean(db.path) + ".salt"; fileExists(salt) {
				return fmt.Errorf("the database file is encrypted (%s exists): open it with its encryption key (encryption_key_file): %w", salt, err)
			}
		}
		return fmt.Errorf("failed to deserialize meta page: %w", err)
	}

	if err := meta.Validate(); err != nil {
		return fmt.Errorf("invalid database: %w", err)
	}

	// Open WAL if enabled. In ReadOnly mode, inspect the WAL strictly O_RDONLY
	// (safe on chmod 0444 files and :ro mounts): an absent, empty, or cleanly
	// checkpointed WAL needs no recovery, while uncheckpointed records require
	// a read-write recovery pass first.
	openWAL := db.options.CoreStorage.WALEnabled != nil && *db.options.CoreStorage.WALEnabled && db.path != ":memory:"
	if openWAL && db.options.CoreStorage.ReadOnly {
		var walCipher cipher.AEAD
		if encBackend, ok := db.backend.(*storage.EncryptedBackend); ok {
			walCipher = encBackend.GetCipher()
		}
		dirtyWAL, walErr := storage.WALHasUncheckpointedRecords(db.path+".wal", walCipher)
		if walErr != nil {
			return fmt.Errorf("failed to inspect WAL: %w", walErr)
		}
		if dirtyWAL {
			return fmt.Errorf("%w: database %s has uncheckpointed WAL records; open read-write first to recover", ErrReadOnlyDatabase, db.path)
		}
		openWAL = false
	}
	var archiveReplayOps []storage.WALReplayOp
	var archiveHitBound bool
	if db.options.CoreStorage.RecoverWALArchiveDir != "" && !db.options.CoreStorage.ReadOnly && db.path != ":memory:" {
		var walCipher cipher.AEAD
		if encBackend, ok := db.backend.(*storage.EncryptedBackend); ok {
			walCipher = encBackend.GetCipher()
		}
		res, recErr := storage.ReplayWALArchive(
			db.options.CoreStorage.RecoverWALArchiveDir,
			db.pool,
			walCipher,
			db.options.CoreStorage.RecoverMaxLSN,
			db.options.CoreStorage.RecoverUntilTime,
		)
		if recErr != nil {
			return fmt.Errorf("failed to replay WAL archive: %w", recErr)
		}
		archiveReplayOps = res.ReplayOps
		archiveHitBound = res.HitBound
	}

	if openWAL {
		walPath := db.path + ".wal"
		wal, err := storage.OpenWAL(walPath)
		if err != nil {
			return fmt.Errorf("failed to open WAL: %w", err)
		}
		db.wal = wal

		// If encryption is enabled, share the cipher with WAL for encrypted WAL records
		if encBackend, ok := db.backend.(*storage.EncryptedBackend); ok {
			wal.SetEncryptionCipher(encBackend.GetCipher())
		}
		if db.options.CoreStorage.WALArchiveDir != "" {
			if err := wal.SetArchiveDir(db.options.CoreStorage.WALArchiveDir); err != nil {
				return fmt.Errorf("failed to configure WAL archive directory: %w", err)
			}
		}

		db.pool.SetWAL(wal)

		// Enable group commit based on SyncMode
		switch db.options.CoreStorage.SyncMode {
		case SyncNormal:
			wal.EnableAdaptiveGroupCommit()
		case SyncOff:
			wal.EnableGroupCommit(0, 0)
		default: // SyncFull
			// immediate sync (default behavior)
		}

		// Recover from WAL if needed (honoring optional RecoverMaxLSN / RecoverUntilTime for PITR).
		if !archiveHitBound && wal.LSN() > wal.CheckpointLSN() {
			var recErr error
			if db.options.CoreStorage.RecoverMaxLSN > 0 || !db.options.CoreStorage.RecoverUntilTime.IsZero() {
				recErr = wal.RecoverWithBounds(db.pool, db.options.CoreStorage.RecoverMaxLSN, db.options.CoreStorage.RecoverUntilTime)
			} else {
				recErr = wal.Recover(db.pool)
			}
			if recErr != nil {
				return fmt.Errorf("failed to recover from WAL: %w", recErr)
			}
		}
	}

	// Open root B+Tree
	rootTree, err := btree.OpenBTreeStrict(db.pool, meta.RootPageID)
	if err != nil {
		return fmt.Errorf("failed to open root B+Tree: %w", err)
	}
	db.rootTree = rootTree
	if meta.RegistryID != 0 {
		reg, err := btree.OpenBTreeStrict(db.pool, meta.RegistryID)
		if err != nil {
			return fmt.Errorf("failed to open tree registry: %w", err)
		}
		db.registry = reg
		btree.SetTreeRegistry(db.pool, reg)
	}
	db.metaFreeList = meta.FreeListID

	// Load catalog - schema and data are now stored in the B+Tree pages
	db.catalog = catalog.New(db.rootTree, db.pool, db.wal)
	db.setScratchPrefix()
	db.catalog.SetDefaultCollation(db.options.DefaultCollation)
	// @@secure_file_priv names the directory, with MySQL's trailing slash
	// (NULL without one), scoped to this catalog instance.
	priv := ""
	if dirs := db.options.Security.FDWAllowedDirs; len(dirs) > 0 {
		if abs, err := filepath.Abs(dirs[0]); err == nil {
			priv = abs + string(filepath.Separator)
		}
	}
	db.catalog.SetSecureFilePriv(priv)
	if !db.options.CoreStorage.InMemory && db.path != "" && db.path != ":memory:" {
		if uuid, err := catalog.LoadOrCreateServerUUID(filepath.Dir(db.path), db.options.CoreStorage.ReadOnly); err == nil {
			db.catalog.SetServerUUID(uuid)
		}
	}
	db.catalog.SetStatusProvider(db.statusRows)
	db.catalog.SetDigestTables(db.digestTableRows)
	db.catalog.SetParallelOptions(db.options.ParallelQuery.Workers, db.options.ParallelQuery.Threshold)
	db.catalog.SetMaxTransactionWriteBytes(db.options.maxTransactionWriteBytes())
	db.catalog.SetMaxIntermediateRows(db.options.maxIntermediateRows())

	// Load catalog metadata from the B+Tree
	if err := db.catalog.Load(); err != nil {
		return fmt.Errorf("failed to load catalog: %w", err)
	}
	if db.options.CoreStorage.ReadOnly {
		db.catalog.SetServerReadOnly(true)
	} else {
		if err := db.reclaimUnreferencedPages(); err != nil {
			return err
		}
	}

	// Replay any logical WAL operations that were not flushed to pages before
	// the last crash.  This restores primary table data; indexes may need
	// rebuilding if they were updated after the WAL records were written.
	if len(archiveReplayOps) > 0 {
		if err := db.catalog.ReplayWALOps(archiveReplayOps); err != nil {
			return fmt.Errorf("failed to replay archived WAL operations: %w", err)
		}
	}
	if db.wal != nil && !archiveHitBound {
		if ops := db.wal.GetReplayOps(); len(ops) > 0 {
			if err := db.catalog.ReplayWALOps(ops); err != nil {
				return fmt.Errorf("failed to replay WAL operations: %w", err)
			}
		}
	}
	// Tombstone counts live in memory; recount them so autovacuum sees
	// rows deleted before this open. The count reads every table, so it runs
	// in the background: an open reads no table data (autovacuum waits for
	// it, waitDeadTupleCount).
	counted := make(chan struct{})
	db.deadTuplesCounted = counted
	go func() {
		defer close(counted)
		db.catalog.CountDeadTuplesUntil(db.closed.Load)
	}()
	// Column-level UNIQUE is a unique index since this version; older
	// databases get theirs on open (skip disk mutation in ReadOnly mode).
	if !db.options.CoreStorage.ReadOnly {
		if err := db.indexAllUniqueColumns(); err != nil {
			return fmt.Errorf("indexing UNIQUE columns: %w", err)
		}
	}
	db.loadDatabaseNames()

	// Initialize common subsystems: FDW, RLS, txnMgr, query cache, optimizer,
	// replication, backup, and slow-query log.
	if err := db.initializeCommonComponents(); err != nil {
		return err
	}

	return nil
}

// reclaimUnreferencedPages puts every page of the data file that no loaded
// tree references on the buffer pool's free list (P7). Pages of dropped
// tables and indexes, of trees replaced by VACUUM or index rebuilds and of
// temporary trees are only released here, on open: in a running database a
// transaction may still roll the DROP back or hold the old tree. Pages a
// shrinking tree stops using are released as soon as its flush succeeds.
func (db *DB) reclaimUnreferencedPages() error {
	if db.path == ":memory:" || db.options.CoreStorage.InMemory || db.catalog == nil || db.pool == nil {
		return nil
	}
	if err := db.ensureRegistry(); err != nil {
		return err
	}
	if db.registry != nil && db.catalog.AllTreesPaged() {
		return db.reclaimWithRegistry()
	}
	return db.reclaimByWalking()
}

// ensureRegistry creates the tree registry of a database whose trees just
// became paged (legacy trees converted on open, btree convertLegacyTree):
// it lists every tree the catalog uses, and the meta page names it.
func (db *DB) ensureRegistry() error {
	if db.registry != nil || !btree.PagedTreesEnabled() || !db.catalog.AllTreesPaged() {
		return nil
	}
	reg, err := btree.NewBTree(db.pool)
	if err != nil {
		return fmt.Errorf("failed to create tree registry: %w", err)
	}
	for _, id := range db.catalog.ReferencedRoots() {
		if err := reg.RegisterHeader(id); err != nil {
			return fmt.Errorf("failed to register tree %d: %w", id, err)
		}
	}
	if err := storage.SetRegistryPage(db.backend, reg.RootPageID()); err != nil {
		return fmt.Errorf("failed to record the tree registry: %w", err)
	}
	db.registry = reg
	btree.SetTreeRegistry(db.pool, reg)
	return nil
}

// reclaimByWalking frees every page no tree references, walking all trees.
func (db *DB) reclaimByWalking() error {
	referenced, err := db.catalog.ReferencedPages()
	if err != nil {
		// Every tree the catalog loads is a *btree.BTree; anything else means
		// pages could be in use without being visible here, so reuse none.
		if l := db.options.CoreStorage.Logger; l != nil {
			l.Warnf("not reusing free pages: %v", err)
		}
		return nil
	}
	if db.registry != nil {
		referenced = append(referenced, db.registry.PageIDs()...)
	}
	if db.metaFreeList != 0 {
		// A free list written while every tree was paged is stale once a
		// legacy tree exists (checkpoints stop writing it): keep its pages,
		// and drop it from the meta page so no open trusts it.
		if _, chain, err := storage.ReadFreeList(db.backend, db.metaFreeList); err == nil {
			referenced = append(referenced, chain...)
		}
		if err := storage.SetFreeListPage(db.backend, 0); err != nil {
			return fmt.Errorf("failed to drop the stale free list: %w", err)
		}
		db.metaFreeList = 0
	}
	used := make(map[uint32]struct{}, len(referenced)+1)
	used[0] = struct{}{} // meta page
	for _, id := range referenced {
		used[id] = struct{}{}
	}
	var free []uint32
	for id := uint32(1); id < db.pool.AllocatedPageCount(); id++ {
		if _, ok := used[id]; !ok {
			free = append(free, id)
		}
	}
	if err := db.pool.SetFreePages(free); err != nil {
		return fmt.Errorf("failed to set free pages: %w", err)
	}
	return nil
}

// reclaimWithRegistry sets up the free pages of a database whose trees are
// all paged: the free list of the last checkpoint image (or, the first
// time, a walk of every tree), plus the pages of registered trees the
// catalog no longer references (dropped tables and indexes, temporary
// tables, DDL that failed). Checkpoints write the free list from then on.
func (db *DB) reclaimWithRegistry() error {
	referenced := map[uint32]bool{db.registry.RootPageID(): true}
	for _, id := range db.catalog.ReferencedRoots() {
		referenced[id] = true
	}
	registered, err := db.registry.RegisteredTrees()
	if err != nil {
		return fmt.Errorf("failed to read the tree registry: %w", err)
	}
	var chain []uint32
	if db.metaFreeList != 0 {
		var free []uint32
		free, chain, err = storage.ReadFreeList(db.backend, db.metaFreeList)
		if err != nil {
			return fmt.Errorf("failed to read the free list: %w", err)
		}
		// A page allocated and freed before any flush wrote it (a large
		// transaction's spill trees, dropped at its end) is on the list
		// but past the end of the file: it is not allocated space, and
		// growing the file hands it out again.
		inFile := free[:0]
		for _, id := range free {
			if id < db.pool.AllocatedPageCount() {
				inFile = append(inFile, id)
			}
		}
		free = inFile
		if err := db.pool.SetFreePages(free); err != nil {
			return fmt.Errorf("failed to set free pages: %w", err)
		}
		for _, id := range registered {
			if !referenced[id] {
				if err := btree.FreeTree(db.pool, id); err != nil {
					return fmt.Errorf("failed to free dropped tree %d: %w", id, err)
				}
			}
		}
	} else if err := db.reclaimByWalking(); err != nil {
		return err
	}
	for _, id := range registered {
		if !referenced[id] {
			if err := db.registry.UnregisterTree(id); err != nil {
				return err
			}
		}
	}
	db.pool.SetFreeListPersistence(true, chain)
	return nil
}

func (db *DB) initializeBackupManager() {
	if db.options.Backup.Dir == "" && (db.options.CoreStorage.InMemory || db.path == ":memory:") {
		db.backupMgr = nil
		return
	}

	backupConfig := &backup.Config{
		BackupDir:        db.options.Backup.Dir,
		RetentionPeriod:  db.options.Backup.Retention,
		MaxBackups:       db.options.Backup.MaxBackups,
		CompressionLevel: db.options.Backup.CompressionLevel,
		Encrypt:          db.options.Backup.Encrypt,
		KeyFile:          db.options.Backup.KeyFile,
	}
	if backupConfig.BackupDir == "" {
		backupConfig.BackupDir = defaultBackupDirForDatabase(db.path)
	}
	db.backupMgr = backup.NewManager(backupConfig, db)
}

func defaultBackupDirForDatabase(path string) string {
	if strings.TrimSpace(path) == "" || path == ":memory:" {
		return "./backups"
	}
	return filepath.Clean(path) + ".backups"
}

// Close closes the database
// Shutdown gracefully shuts down the database with a timeout

// signalShutdown closes shutdownCh exactly once, whether shutdown was
// initiated by Shutdown or by Close. Both paths must go through this helper:
// Close previously closed the channel via a select/default probe, so a later
// Shutdown fired shutdownOnce's close on the already-closed channel and
// panicked with "close of closed channel". sync.Once makes the close
// idempotent and race-free across concurrent Close/Shutdown callers.
func (db *DB) signalShutdown() {
	db.shutdownOnce.Do(func() {
		close(db.shutdownCh)
	})
}

func (db *DB) Shutdown(ctx context.Context) error {
	db.signalShutdown()

	// Wait for active connections to complete or timeout
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Timeout reached, force close
			return db.Close()
		case <-ticker.C:
			if db.activeConns.Load() == 0 {
				// All connections released
				return db.Close()
			}
		}
	}
}

// Close closes the database immediately

func (db *DB) Close() error {
	// Stop replication BEFORE acquiring db.mu: the slave apply path executes
	// replicated statements through Exec (db.mu.RLock) and the master snapshot
	// path takes db.mu.Lock, so stopping the manager while holding db.mu can
	// deadlock with an in-flight apply/snapshot. Manager.Stop is idempotent.
	var replicationStopErr error
	if db.replicationMgr != nil {
		replicationStopErr = db.replicationMgr.Stop()
	}
	if db.replRowMode {
		// Leave the process-wide write observer (catalog_replication_rows.go).
		db.catalog.SetReplicationCapture(false)
	}

	// Stop the scheduler BEFORE acquiring db.mu as well: Stop waits for
	// in-flight jobs, and a scheduled hot backup ends with EndHotBackup,
	// which takes db.mu — holding it here deadlocked Close against a backup
	// that was running (Scheduler.Stop is idempotent; the call below stays
	// for callers that reach it otherwise).
	if db.scheduler != nil {
		db.scheduler.Stop()
	}
	db.stopEventScheduler() // before db.mu: a running event takes it

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed.Load() {
		return nil
	}

	db.closed.Store(true)
	if db.catalog != nil {
		// Transactions left open end after the pool closes; their
		// dropped trees are freed by the next open.
		db.catalog.StopTreeReclaim()
	}

	// Signal shutdown — must share shutdownOnce with Shutdown so that
	// Close→Shutdown (either order, or concurrent) closes the channel exactly once.
	db.signalShutdown()

	// Stop metrics collection
	if db.metrics != nil {
		db.metrics.Stop()
	}
	if db.unregisterSlowQueryLog != nil {
		db.unregisterSlowQueryLog()
	}
	if db.unregisterStorageStats != nil {
		db.unregisterStorageStats()
	}
	if db.unregisterQueryMetrics != nil {
		db.unregisterQueryMetrics()
	}

	// Stop scheduler (vacuum, analyze, and other maintenance jobs)
	if db.scheduler != nil {
		db.scheduler.Stop()
	}

	// Stop the transaction manager's deadlock detector goroutine
	if db.txnMgr != nil {
		db.txnMgr.Stop()
	}

	// Stop the query cache's cleanup goroutine (leaks one goroutine per
	// Open/Close cycle otherwise when EnableQueryCache is set).
	if db.catalog != nil {
		db.catalog.DisableQueryCache()
	}

	// Wait for the background dead-tuple counter (cancelled by db.closed.Store(true)
	// above) to exit before closing the buffer pool and backend.
	if db.deadTuplesCounted != nil {
		<-db.deadTuplesCounted
	}

	// Flush and close the slow query log file handle
	if db.slowQueryLog != nil {
		db.slowQueryLog.Close()
	}

	var errs []error

	// Serialize all page-flush operations during close so that no concurrent
	// btree flush can race with BufferPool.FlushAll.
	db.flushMu.Lock()

	// In ReadOnly mode, drop cached pages without writing anything to disk,
	// truncating WAL, or committing the rollback journal.
	if db.options.CoreStorage.ReadOnly {
		btree.SetTreeRegistry(db.pool, nil)
		db.pool.DiscardAll()
	} else {
		// Save catalog metadata to B+Tree (if not in-memory)
		saveFailed := false
		if !db.options.CoreStorage.InMemory && db.path != ":memory:" {
			if err := closeCatalogSave(db); err != nil {
				saveFailed = true
				errs = append(errs, fmt.Errorf("save catalog: %w", err))
			}

			// Update meta page with current root page ID
			if err := db.saveMetaPage(); err != nil {
				saveFailed = true
				errs = append(errs, fmt.Errorf("save meta page: %w", err))
			}
		}

		// Perform WAL checkpoint before closing pool (checkpoint needs pool access).
		// Never checkpoint after a failed save: the checkpoint truncates the WAL,
		// which is then the only durable copy of the data that did not reach the
		// data file. Keeping it lets the next Open replay every acknowledged write.
		consistent := !saveFailed
		if db.wal != nil && !saveFailed {
			if err := db.wal.Checkpoint(db.pool); err != nil {
				consistent = false
				errs = append(errs, fmt.Errorf("checkpoint WAL: %w", err))
			}
		}

		// Without a WAL the close itself makes the next image: it must list the
		// free pages of the trees it writes.
		if db.wal == nil && consistent {
			if err := storage.PersistFreeList(db.pool); err != nil {
				consistent = false
				errs = append(errs, fmt.Errorf("write free list: %w", err))
			}
		}
		// Flush buffer pool (after checkpoint)
		btree.SetTreeRegistry(db.pool, nil)
		if err := db.pool.Close(); err != nil {
			consistent = false
			errs = append(errs, fmt.Errorf("close buffer pool: %w", err))
		}
		// End the rollback-journal epoch only on a clean close. Otherwise the
		// journal is kept, and the next Open rolls the file back to its last
		// consistent image and replays the WAL over it.
		if consistent {
			if err := storage.CommitJournal(db.backend); err != nil {
				errs = append(errs, fmt.Errorf("commit rollback journal: %w", err))
			}
		}
	}

	db.flushMu.Unlock()

	// Close audit logger
	if db.auditLogger != nil {
		if err := db.auditLogger.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close audit logger: %w", err))
		}
	}

	// Replication manager was stopped before db.mu was acquired (see above);
	// surface any error from that shutdown here.
	if replicationStopErr != nil {
		errs = append(errs, fmt.Errorf("close replication manager: %w", replicationStopErr))
	}

	// Close WAL
	if db.wal != nil {
		if err := db.wal.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close WAL: %w", err))
		}
	}

	// Close backend
	if err := db.backend.Close(); err != nil {
		errs = append(errs, fmt.Errorf("backend close: %w", err))
	}
	return errors.Join(errs...)
}

// startScheduler initializes and starts the job scheduler, registering
// default maintenance jobs (auto-vacuum, analyze).

func (db *DB) startScheduler() {
	workers := db.options.Scheduler.Workers
	if workers <= 0 {
		workers = 2
	}
	tick := db.options.Scheduler.TickInterval
	if tick <= 0 {
		tick = 1 * time.Second
	}
	db.scheduler = scheduler.NewWithInterval(workers, db.options.CoreStorage.Logger, tick)

	// Register auto-vacuum job
	if db.options.Maintenance.EnableAutoVacuum {
		interval := db.options.Maintenance.AutoVacuumInterval
		if interval <= 0 {
			interval = 1 * time.Minute
		}
		threshold := db.options.Maintenance.AutoVacuumThreshold
		if threshold <= 0 {
			threshold = 0.2
		}
		vacuumJob := &scheduler.Job{
			ID:       "auto-vacuum",
			Name:     "Auto Vacuum",
			Type:     scheduler.JobTypeVacuum,
			Interval: interval,
			Enabled:  true,
			Fn: func(ctx context.Context) error {
				return db.runAutoVacuumJob(threshold)
			},
		}
		if err := db.scheduler.Register(vacuumJob); err != nil {
			db.options.CoreStorage.Logger.Warnf("Failed to register auto-vacuum job: %v", err)
		}
	}

	// Register analyze job
	analyzeInterval := db.options.Scheduler.AnalyzeInterval
	if analyzeInterval <= 0 {
		analyzeInterval = 1 * time.Hour
	}
	analyzeJob := &scheduler.Job{
		ID:       "auto-analyze",
		Name:     "Auto Analyze",
		Type:     scheduler.JobTypeAnalyze,
		Interval: analyzeInterval,
		Enabled:  true,
		Fn: func(ctx context.Context) error {
			return db.runAnalyzeJob()
		},
	}
	if err := db.scheduler.Register(analyzeJob); err != nil {
		db.options.CoreStorage.Logger.Warnf("Failed to register auto-analyze job: %v", err)
	}

	// Register checkpoint job
	if db.options.Maintenance.EnableAutoCheckpoint {
		checkpointInterval := db.options.Maintenance.CheckpointInterval
		if checkpointInterval <= 0 {
			checkpointInterval = 5 * time.Minute
		}
		checkpointJob := &scheduler.Job{
			ID:       "auto-checkpoint",
			Name:     "Auto Checkpoint",
			Type:     scheduler.JobTypeCheckpoint,
			Interval: checkpointInterval,
			Enabled:  true,
			Fn: func(ctx context.Context) error {
				return db.runCheckpointJob()
			},
		}
		if err := db.scheduler.Register(checkpointJob); err != nil {
			db.options.CoreStorage.Logger.Warnf("Failed to register auto-checkpoint job: %v", err)
		}
		if limit := db.walCheckpointBytes(); limit > 0 {
			walSizeJob := &scheduler.Job{
				ID:       "wal-size-checkpoint",
				Name:     "WAL Size Checkpoint",
				Type:     scheduler.JobTypeCheckpoint,
				Interval: 15 * time.Second,
				Enabled:  true,
				Fn: func(ctx context.Context) error {
					return db.checkpointIfWALLarger(limit)
				},
			}
			if err := db.scheduler.Register(walSizeJob); err != nil {
				db.options.CoreStorage.Logger.Warnf("Failed to register WAL size checkpoint job: %v", err)
			}
		}
	}

	// Scheduled hot backups: consistent copies taken through the backup
	// manager's hot-backup protocol, unlike copying the live files.
	if db.options.Backup.Interval > 0 && db.backupMgr != nil {
		backupJob := &scheduler.Job{
			ID:       "auto-backup",
			Name:     "Scheduled Backup",
			Type:     scheduler.JobTypeCustom,
			Interval: db.options.Backup.Interval,
			Timeout:  time.Hour,
			Enabled:  true,
			Fn: func(ctx context.Context) error {
				b, err := db.CreateBackup(ctx, "full")
				if err != nil {
					return fmt.Errorf("scheduled backup: %w", err)
				}
				if l := db.options.CoreStorage.Logger; l != nil {
					l.Infof("Scheduled backup %s completed (%d bytes)", b.ID, b.Size)
				}
				return nil
			},
		}
		if err := db.scheduler.Register(backupJob); err != nil {
			db.options.CoreStorage.Logger.Warnf("Failed to register scheduled backup job: %v", err)
		}
	}

	db.scheduler.Start()
	db.startEventScheduler() // CREATE EVENT bodies (events.go)
}

// runAutoVacuumJob checks all tables and vacuums those exceeding the dead-tuple threshold.

func (db *DB) runAutoVacuumJob(threshold float64) error {
	db.waitDeadTupleCount()
	db.mu.RLock() // a replication snapshot replaces db.catalog under db.mu
	defer db.mu.RUnlock()
	tables := db.catalog.ListTablesNeedingVacuum(threshold)
	for _, tableName := range tables {
		if err := db.catalog.VacuumTable(tableName, db.options.Maintenance.AutoVacuumRetention); err != nil {
			if db.options.CoreStorage.Logger != nil {
				db.options.CoreStorage.Logger.Warnf("AutoVacuum failed for table %s: %v", tableName, err)
			}
		} else {
			if db.options.CoreStorage.Logger != nil {
				db.options.CoreStorage.Logger.Infof("AutoVacuum completed for table %s", tableName)
			}
		}
	}
	return nil
}

// runAnalyzeJob runs ANALYZE on all tables to update query planner statistics.

func (db *DB) runAnalyzeJob() error {
	db.mu.RLock() // a replication snapshot replaces db.catalog under db.mu
	defer db.mu.RUnlock()
	tables := db.catalog.ListTables()
	for _, tableName := range tables {
		if err := db.catalog.Analyze(tableName); err != nil {
			if db.options.CoreStorage.Logger != nil {
				db.options.CoreStorage.Logger.Warnf("AutoAnalyze failed for table %s: %v", tableName, err)
			}
		} else {
			if db.options.CoreStorage.Logger != nil {
				db.options.CoreStorage.Logger.Infof("AutoAnalyze completed for table %s", tableName)
			}
		}
	}
	return nil
}

// runCheckpointJob performs a WAL checkpoint to truncate the log and flush
// dirty pages.  Called by the scheduler; safe to run concurrently with reads.
// DB.Checkpoint takes flushMu exclusively so it cannot interleave with a commit's
// WAL-append/page-apply sequence — otherwise it could truncate a WAL record whose
// page mutation is not yet in the buffer pool and lose a committed write on crash.
func (db *DB) runCheckpointJob() error {
	if err := db.Checkpoint(); err != nil {
		if db.options.CoreStorage.Logger != nil {
			db.options.CoreStorage.Logger.Warnf("AutoCheckpoint failed: %v", err)
		}
		return err
	}
	if db.options.CoreStorage.Logger != nil {
		db.options.CoreStorage.Logger.Info("AutoCheckpoint completed")
	}
	return nil
}

// defaultCheckpointWALBytes is the WAL size past which a checkpoint runs
// before its interval is due.
const defaultCheckpointWALBytes = 256 << 20

func (db *DB) walCheckpointBytes() int64 {
	switch n := db.options.Maintenance.CheckpointWALBytes; {
	case n < 0:
		return 0
	case n == 0:
		return defaultCheckpointWALBytes
	default:
		return n
	}
}

// checkpointIfWALLarger checkpoints when the WAL file is larger than limit.
func (db *DB) checkpointIfWALLarger(limit int64) error {
	db.mu.RLock() // a replication snapshot replaces db.wal under db.mu
	noWAL := db.wal == nil
	db.mu.RUnlock()
	if db.path == ":memory:" || noWAL {
		return nil
	}
	info, err := os.Stat(db.path + ".wal")
	if err != nil || info.Size() <= limit {
		return nil
	}
	return db.runCheckpointJob()
}

// GetScheduler returns the job scheduler for advanced usage.

// commitWindowHook, when set, runs in an SQL COMMIT's commit window before
// the transaction is applied; tests use it to make COMMIT fail and check
// the rollback. The window used to flush every table tree here, which
// rewrote whole trees on every COMMIT (O(table size): sysbench
// oltp_read_write ran at 21 transactions per second on 100,000 rows) and
// was not needed: the WAL makes the commit durable and checkpoints flush.
// Tx.Commit dropped the same flush earlier (72211ae).
var commitWindowHook func(db *DB) error

// setScratchPrefix gives a disk database's large transactions scratch
// files next to its file for their spilled writes, removing any a crash
// left behind (a running process holds the database file's lock, so
// they are not another process's).
func (db *DB) setScratchPrefix() {
	if db.path == "" || db.path == ":memory:" || db.options.CoreStorage.InMemory {
		return
	}
	prefix := db.path + ".spill-"
	storage.RemoveScratchFiles(prefix)
	db.catalog.SetScratchPrefix(prefix)
}

// ServerUUID returns the database's persisted server UUID (from auto.cnf on
// disk databases, or the process fallback UUID for in-memory databases).
func (db *DB) ServerUUID() string {
	if db == nil || db.catalog == nil {
		return ""
	}
	return db.catalog.ServerUUID()
}

// fileExists reports whether path names an existing file.
func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
