package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	cblogger "github.com/cobaltdb/cobaltdb/pkg/logger"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/cobaltdb/cobaltdb/pkg/server"
)

// generateRandomPassword generates a secure random password
func generateRandomPassword(length int) (string, error) {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*"
	// Rejection sampling: mapping raw bytes straight through %len(charset)
	// over-draws the first 256%len(charset) characters (256%70 = 46), giving
	// the admin credential a non-uniform distribution (CWE-195). Rejecting
	// bytes at or above the largest multiple of len(charset) keeps the
	// remaining modulo mapping uniform.
	maxUnbiased := 256 - (256 % len(charset))
	b := make([]byte, length)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("failed to generate secure random password: %w", err)
	}
	for i := range b {
		for int(b[i]) >= maxUnbiased {
			if _, err := rand.Read(b[i : i+1]); err != nil {
				return "", fmt.Errorf("failed to generate secure random password: %w", err)
			}
		}
		b[i] = charset[int(b[i])%len(charset)]
	}
	return string(b), nil
}

var version = "dev"

// resolveBinlogDir returns the explicit CLI flag value when set, otherwise
// falling back to COBALTDB_BINLOG_DIR.
func resolveBinlogDir(flagVal, envVal string) string {
	if v := strings.TrimSpace(flagVal); v != "" {
		return v
	}
	return strings.TrimSpace(envVal)
}

func resolveServerID(flagVal uint, envVal string) uint32 {
	const maxServerID = uint(0xFFFFFFFF)
	if flagVal > 1 && flagVal <= maxServerID {
		return uint32(flagVal) // #nosec G115 -- range checked above.
	}
	if s := strings.TrimSpace(envVal); s != "" {
		if parsed, err := strconv.ParseUint(s, 10, 32); err == nil && parsed >= 1 {
			return uint32(parsed)
		}
	}
	if flagVal >= 1 && flagVal <= maxServerID {
		return uint32(flagVal) // #nosec G115 -- range checked above.
	}
	return 1
}

func main() {
	// Install the environment-selected logger before parsing optional config so
	// even early startup and configuration failures follow the requested format.
	logFormat, err := resolveLogFormat("", os.Getenv("COBALTDB_LOG_FORMAT"))
	if err != nil {
		log.Fatalf("Invalid environment configuration: %v", err)
	}
	serverLogger := configureServerLogging(logFormat, os.Stderr)

	var (
		showVersion         = flag.Bool("version", false, "print version and exit")
		dataDir             = flag.String("data", "./data", "data directory")
		address             = flag.String("addr", "127.0.0.1:4200", "wire protocol address")
		mysqlAddr           = flag.String("mysql-addr", "127.0.0.1:3307", "MySQL protocol address")
		enableMySQL         = flag.Bool("mysql", true, "enable MySQL protocol")
		mysqlWaitTimeout    = flag.Int("mysql-wait-timeout", 28800, "seconds a MySQL connection may stay idle before the server closes it (MySQL's wait_timeout)")
		mysqlMaxPacket      = flag.Int("mysql-max-allowed-packet", 64<<20, "largest statement a MySQL client may send, in bytes (MySQL's max_allowed_packet; 1 KiB to 1 GiB)")
		localInfile         = flag.Bool("local-infile", true, "allow MySQL LOAD DATA LOCAL INFILE transfers (set false to refuse with error 3948)")
		maxLocalInfileBytes = flag.Int64("max-local-infile-bytes", 0, "maximum bytes accepted in a single LOAD DATA LOCAL INFILE stream (0 = unlimited)")
		indexAdvisor        = flag.Bool("index-advisor", true, "enable per-query index advisor pattern analysis on the hot query path")
		multiDatabase       = flag.Bool("multi-database", false, "keep each MySQL database (CREATE DATABASE, USE) as its own engine database under <data>/databases/<name>; without it every database name refers to the one database. Names the default database already knows stay with it")
		mysqlAutoTLS        = flag.Bool("mysql-auto-tls", true, "without -tls, offer optional TLS on the MySQL protocol with a self-signed certificate kept in the data directory (MySQL's auto_generate_certs; clients that require TLS, such as MariaDB 11.4+ tools, need it)")
		mysqlAuthPlugin     = flag.String("mysql-auth-plugin", "caching_sha2_password", "authentication plugin the MySQL handshake announces: caching_sha2_password or mysql_native_password (clients may answer with either)")
		inMemory            = flag.Bool("memory", false, "use in-memory storage")
		cacheSize           = flag.Int("cache", 32768, "buffer pool size in 4 KiB pages (32768 = 128 MiB)")
		maxConnections      = flag.Int("max-connections", 0, "maximum concurrent connections (0 = default)")
		connectionTimeout   = flag.Duration("connection-timeout", 0, "connection acquisition/read timeout (0 = default)")
		queryTimeout        = flag.Duration("query-timeout", 0, "statement timeout (0 = none, as in MySQL)")
		authEnabled         = flag.Bool("auth", true, "enable authentication")
		adminUser           = flag.String("admin-user", "admin", "default admin username")
		adminPass           = flag.String("admin-pass", "", "admin password (generated securely if not set)")
		tlsEnabled          = flag.Bool("tls", false, "enable TLS")
		tlsCert             = flag.String("tls-cert", "", "TLS certificate file")
		tlsKey              = flag.String("tls-key", "", "TLS key file")
		tlsGenCert          = flag.Bool("tls-gen-cert", false, "auto-generate self-signed TLS certificate")

		// Production features
		healthAddr           = flag.String("health-addr", "127.0.0.1:8420", "health check HTTP address")
		enableHealthServer   = flag.Bool("health-server", true, "enable health check HTTP server")
		healthTLS            = flag.Bool("health-tls", false, "serve health/metrics HTTP endpoints over TLS using the server's -tls certificate")
		enableCircuitBreaker = flag.Bool("circuit-breaker", true, "enable circuit breaker")
		enableRetry          = flag.Bool("retry", true, "enable retry logic")
		allowRemoteMetrics   = flag.Bool("remote-metrics", false, "allow Prometheus metrics endpoint from non-loopback clients")
		adminToken           = flag.String("admin-token", "", "admin API bearer token for protected health server endpoints")
		allowCleartextAuth   = flag.Bool("allow-cleartext-auth", false, "allow authenticated non-loopback listeners without encrypted transport")
		configFile           = flag.String("config", "", "path to configuration file (default: not loaded)")
		shutdownTimeout      = flag.Duration("shutdown-timeout", 30*time.Second, "graceful shutdown timeout")
		drainTimeout         = flag.Duration("drain-timeout", 10*time.Second, "connection drain timeout")
		backupDir            = flag.String("backup-dir", "", "directory for scheduled hot backups (default: no scheduled backups)")
		backupInterval       = flag.Duration("backup-interval", 24*time.Hour, "interval between scheduled backups (with -backup-dir)")
		backupKeep           = flag.Int("backup-keep", 7, "scheduled backups to keep (with -backup-dir)")
		backupEncrypt        = flag.Bool("backup-encrypt", false, "encrypt backup artifacts and copied WAL files with AES-256-GCM (requires -backup-key-file)")
		backupKeyFile        = flag.String("backup-key-file", "", "path to 256-bit backup encryption key file (raw 32 bytes, 64 hex chars, or base64)")
		walArchiveDir        = flag.String("wal-archive-dir", "", "directory where checkpoints atomically archive retired WAL segments for multi-checkpoint PITR (env: COBALTDB_WAL_ARCHIVE_DIR)")
		binlogDir            = flag.String("binlog-dir", "", "directory containing MySQL v4 binlog segments served by COM_BINLOG_DUMP_GTID (env: COBALTDB_BINLOG_DIR)")
		fdwAllowedDirs       stringListFlag
	)
	checkpointInterval := flag.Duration("checkpoint-interval", 5*time.Minute, "time between checkpoints, which write committed changes to the data file and shorten the WAL (a checkpoint also runs whenever the WAL passes 256 MiB)")
	serverID := flag.Uint("server-id", 1, "MySQL replication server ID (>= 1; overridden by COBALTDB_SERVER_ID when unset)")
	pprofAddr := flag.String("pprof-addr", "", "loopback address serving Go runtime profiles at /debug/pprof/ (default: off)")
	memoryReturn := flag.Bool("memory-return", true, "return the memory a large statement left in the heap to the operating system once the server is idle (checked every 10 s)")
	memoryLimit := flag.String("memory-limit", "", "soft limit of the server's memory, e.g. 2G or 512M: the garbage collector runs more often as memory use nears it, trading CPU for memory; 0 for none (default: 90% of the cgroup's memory limit when it has one, else the GOMEMLIMIT environment variable or none)")
	defaultTimeZone := flag.String("default-time-zone", "", "zone of a session's time_zone SYSTEM, read by NOW() and CURRENT_TIMESTAMP: UTC (default), an offset such as +03:00, or a zone name such as Europe/Istanbul")
	defaultCollation := flag.String("default-collation", "", "collation of tables created without COLLATE/CHARSET (default: utf8mb4_0900_ai_ci, MySQL 8.4 case-insensitive; use utf8mb4_bin for legacy byte-wise comparisons)")
	sqlMode := flag.String("sql-mode", "", "the server's sql_mode (@@GLOBAL.sql_mode), which MySQL sessions start with (default: MySQL 8.4's, ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION; e.g. STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION keeps zero dates)")
	transactionIsolation := flag.String("transaction-isolation", "", "the server's transaction isolation level (@@GLOBAL.transaction_isolation), which MySQL sessions start with: REPEATABLE-READ (default, MySQL 8.4: one read view per transaction), READ-COMMITTED, SERIALIZABLE or READ-UNCOMMITTED")
	flag.Var(&fdwAllowedDirs, "fdw-allowed-dir", "directory the csv foreign data wrapper may read from (repeatable; default: csv FDW disabled)")
	replFlags := registerReplicationFlags()
	flag.Parse()
	explicitFlags := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })

	// Load optional config-file defaults without replacing explicitly supplied
	// command-line values. Environment variables are applied afterward and
	// therefore retain the documented highest precedence.
	var fileCfg *configFileValues
	if *configFile != "" {
		cv, err := loadConfigFile(*configFile)
		if err != nil {
			log.Fatalf("Failed to load config file: %v", err)
		}
		fileCfg = cv
		logFormat, err = resolveLogFormat(cv.LogFormat, os.Getenv("COBALTDB_LOG_FORMAT"))
		if err != nil {
			log.Fatalf("Invalid logging configuration: %v", err)
		}
		serverLogger = configureServerLogging(logFormat, os.Stderr)
		applyConfigDefaults(cv, explicitFlags, serverFlagValues{
			address: address, mysqlAddr: mysqlAddr, dataDir: dataDir,
			cacheSize: cacheSize, maxConnections: maxConnections,
			connectionTimeout: connectionTimeout, queryTimeout: queryTimeout,
			authEnabled: authEnabled, tlsEnabled: tlsEnabled,
			tlsCert: tlsCert, tlsKey: tlsKey, enableMySQL: enableMySQL,
			mysqlAuthPlugin: mysqlAuthPlugin, mysqlMaxPacket: mysqlMaxPacket, mysqlWaitTimeout: mysqlWaitTimeout, mysqlAutoTLS: mysqlAutoTLS, localInfile: localInfile, maxLocalInfileBytes: maxLocalInfileBytes, indexAdvisor: indexAdvisor, healthAddr: healthAddr, healthTLS: healthTLS, multiDatabase: multiDatabase, binlogDir: binlogDir, serverID: serverID, walArchiveDir: walArchiveDir,
		})
	}

	if *showVersion {
		fmt.Printf("CobaltDB Server %s\n", version)
		os.Exit(0)
	}

	if err := applyEnvOverrides(
		dataDir,
		address,
		mysqlAddr,
		enableMySQL,
		inMemory,
		cacheSize,
		maxConnections,
		connectionTimeout,
		queryTimeout,
		authEnabled,
		tlsEnabled,
		tlsCert,
		tlsKey,
		tlsGenCert,
		healthAddr,
		enableHealthServer,
		enableCircuitBreaker,
		enableRetry,
		allowRemoteMetrics,
		adminToken,
		allowCleartextAuth,
		shutdownTimeout,
		drainTimeout,
	); err != nil {
		log.Fatalf("Invalid environment configuration: %v", err)
	}
	if err := applyBackupEnv(backupDir, backupInterval, backupKeep); err != nil {
		log.Fatalf("Invalid environment configuration: %v", err)
	}
	if err := applyBackupEncryptionEnv(backupEncrypt, backupKeyFile); err != nil {
		log.Fatalf("Invalid environment configuration: %v", err)
	}
	if err := applyHardeningEnv(localInfile, maxLocalInfileBytes, indexAdvisor, healthTLS); err != nil {
		log.Fatalf("Invalid environment configuration: %v", err)
	}

	// Override admin credentials from environment variables if set.
	if envUser := os.Getenv("COBALTDB_ADMIN_USER"); envUser != "" {
		*adminUser = envUser
	}
	if envPass := os.Getenv("COBALTDB_ADMIN_PASSWORD"); envPass != "" {
		*adminPass = envPass
	}

	// Secure-by-default authentication behavior.
	if *authEnabled {
		if *adminPass == "" {
			generated, err := generateRandomPassword(20)
			if err != nil {
				log.Fatalf("Failed to generate random admin password: %v", err)
			}
			*adminPass = generated
			log.Printf("[SECURITY] Auth enabled. Admin user: %s (password generated securely, not displayed)", *adminUser)
			log.Printf("[SECURITY] Set -admin-pass or COBALTDB_ADMIN_PASSWORD to use a fixed secret.")
		}
	} else {
		log.Printf("[SECURITY WARNING] Authentication is disabled (-auth=false). Do not expose this server publicly.")
	}

	if err := validateAdminCredentials(*authEnabled, *adminUser, *adminPass); err != nil {
		log.Fatalf("Invalid security configuration: %v", err)
	}
	if err := validateAuthTransport(*address, *mysqlAddr, *authEnabled, *tlsEnabled, *enableMySQL, *allowCleartextAuth); err != nil {
		log.Fatalf("Invalid security configuration: %v", err)
	}
	if *authEnabled && *allowCleartextAuth {
		log.Printf("[SECURITY WARNING] Cleartext authentication was explicitly allowed. Use this only for local development or trusted private networks.")
	}
	// Open database
	opts := serverEngineOptions(*cacheSize, *inMemory, *maxConnections, *connectionTimeout, *queryTimeout, fdwAllowedDirs)
	opts.CoreStorage.Logger = serverLogger.WithComponent("engine")
	if err := applyBackupOptions(*backupDir, *backupInterval, *backupKeep, *inMemory, opts); err != nil {
		log.Fatalf("Invalid backup configuration: %v", err)
	}
	if err := applyBackupEncryptionOptions(*backupEncrypt, *backupKeyFile, opts); err != nil {
		log.Fatalf("Invalid backup encryption configuration: %v", err)
	}
	if err := applyConfigEngineOptions(fileCfg, opts); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if explicitFlags["memory-limit"] {
		n, err := parseMemoryLimit(*memoryLimit)
		if err != nil {
			log.Fatalf("Invalid -memory-limit: %v", err)
		}
		applyMemoryLimit(n)
	} else if fileCfg != nil && fileCfg.MemoryLimitSet {
		applyMemoryLimit(fileCfg.MemoryLimit)
	} else if os.Getenv("GOMEMLIMIT") == "" {
		// cgroup_memory_limit.go
		if heap, cgroup := cgroupDefaultMemoryLimit(); heap > 0 {
			applyMemoryLimit(heap)
			log.Printf("Memory limit: %d MiB (%.0f%% of the cgroup's %d MiB; -memory-limit sets another)", heap>>20, cgroupLimitShare*100, cgroup>>20)
		}
	}
	if !explicitFlags["memory-return"] && fileCfg != nil && fileCfg.MemoryReturn != nil {
		*memoryReturn = *fileCfg.MemoryReturn
	}
	if *memoryReturn {
		stopReturn := make(chan struct{})
		defer close(stopReturn)
		go newMemoryReturner().run(memoryReturnInterval, stopReturn) // memory_return.go
	}
	if explicitFlags["checkpoint-interval"] {
		if *checkpointInterval <= 0 {
			log.Fatalf("Invalid -checkpoint-interval: must be positive")
		}
		opts.Maintenance.CheckpointInterval = *checkpointInterval
	}
	if v := strings.TrimSpace(os.Getenv("COBALTDB_WAL_ARCHIVE_DIR")); v != "" {
		*walArchiveDir = v
	}
	if strings.TrimSpace(*walArchiveDir) != "" {
		opts.CoreStorage.WALArchiveDir = strings.TrimSpace(*walArchiveDir)
	}
	if explicitFlags["default-time-zone"] {
		if _, err := engine.ParseTimeZone(*defaultTimeZone, nil); err != nil {
			log.Fatalf("Invalid -default-time-zone: %v", err)
		}
		opts.DefaultTimeZone = *defaultTimeZone
	}
	if mode, set := *sqlMode, explicitFlags["sql-mode"]; set || (fileCfg != nil && fileCfg.SQLMode != nil) {
		if !set {
			mode = *fileCfg.SQLMode
		}
		if err := engine.SetServerSQLMode(mode); err != nil {
			log.Fatalf("Invalid sql_mode %q: %v", mode, err)
		}
	}
	if level, set := *transactionIsolation, explicitFlags["transaction-isolation"]; set || (fileCfg != nil && fileCfg.TransactionIsolation != nil) {
		if !set {
			level = *fileCfg.TransactionIsolation
		}
		if err := engine.SetServerTransactionIsolation(level); err != nil {
			log.Fatalf("Invalid transaction_isolation: %v", err)
		}
	}
	if explicitFlags["default-collation"] {
		if err := validateCollationName(*defaultCollation); err != nil {
			log.Fatalf("Invalid -default-collation: %v", err)
		}
		opts.DefaultCollation = *defaultCollation
	}

	var dbPath string
	if *inMemory {
		dbPath = ":memory:"
	} else {
		cleanDataDir, err := prepareDataDir(*dataDir)
		if err != nil {
			log.Fatalf("Failed to create data directory: %v", err)
		}
		*dataDir = cleanDataDir
		dbPath = filepath.Join(cleanDataDir, "cobalt.cb")
	}
	if err := applyReplicationOptions(replFlags, explicitFlags, fileCfg, *inMemory, *dataDir, opts); err != nil {
		log.Fatalf("Invalid replication configuration: %v", err)
	}

	db, err := engine.Open(dbPath, opts)
	if err != nil {
		log.Fatalf("Failed to open database: %v", err)
	}
	db.SetIndexAdvisorEnabled(*indexAdvisor)

	log.Printf("CobaltDB %s Production Server starting...", version)
	if !*inMemory {
		log.Printf("Data directory: %s", *dataDir)
	} else {
		log.Printf("Mode: in-memory")
	}

	// Setup TLS configuration
	var tlsConfig *server.TLSConfig
	if *tlsEnabled {
		tlsConfig = &server.TLSConfig{
			Enabled:            true,
			CertFile:           *tlsCert,
			KeyFile:            *tlsKey,
			GenerateSelfSigned: *tlsGenCert,
		}
		if *tlsGenCert {
			log.Println("TLS: Auto-generating self-signed certificate")
		}
	}

	// Create production server
	var healthTLSConfig *tls.Config
	if *healthTLS {
		if !*tlsEnabled || tlsConfig == nil {
			log.Fatalf("-health-tls requires -tls to be enabled")
		}
		var err error
		healthTLSConfig, err = server.LoadTLSConfig(tlsConfig)
		if err != nil {
			log.Fatalf("Failed to load TLS config for health server: %v", err)
		}
	}

	prodConfig := &server.ProductionConfig{
		Lifecycle: &server.LifecycleConfig{
			ShutdownTimeout:      *shutdownTimeout,
			DrainTimeout:         *drainTimeout,
			HealthCheckInterval:  5 * time.Second,
			StartupTimeout:       60 * time.Second,
			EnableSignalHandling: true,
			Logger:               serverLogger,
		},
		CircuitBreaker:       engine.DefaultCircuitBreakerConfig(),
		Retry:                engine.DefaultRetryConfig(),
		HealthAddr:           *healthAddr,
		EnableCircuitBreaker: *enableCircuitBreaker,
		EnableLoadShedding:   *enableCircuitBreaker,
		EnableRetry:          *enableRetry,
		EnableHealthServer:   *enableHealthServer,
		AllowRemoteMetrics:   *allowRemoteMetrics,
		HealthTLSConfig:      healthTLSConfig,
		AdminToken:           *adminToken,
		Logger:               serverLogger,
	}

	prodServer := server.NewProductionServer(db, prodConfig)

	finalAdminUser := *adminUser
	finalAdminPass := *adminPass
	// Users and grants managed over SQL persist next to the data files.
	var userStorePath string
	if dbPath != ":memory:" {
		userStorePath = filepath.Join(filepath.Dir(dbPath), "users.json")
	}

	// Create wire protocol server
	srv, err := server.New(prodServer, &server.Config{
		Address:            *address,
		MaxConnections:     *maxConnections,
		ReadTimeout:        durationSeconds(*connectionTimeout),
		WriteTimeout:       durationSeconds(*queryTimeout),
		AuthEnabled:        *authEnabled,
		RequireAuth:        *authEnabled,
		DefaultAdminUser:   finalAdminUser,
		DefaultAdminPass:   finalAdminPass,
		UserStorePath:      userStorePath,
		TLS:                tlsConfig,
		AllowCleartextAuth: *allowCleartextAuth,
		Logger:             serverLogger,
	})
	if err != nil {
		log.Fatalf("Failed to create server: %v", err)
	}
	// Every login attempt on either protocol goes to the audit log (when
	// one is configured); failed ones were not recorded anywhere before.
	srv.GetAuthenticator().SetAuthEventHook(func(e auth.AuthEvent) {
		db.LogAuthEvent(e.Username, e.Source, e.Method, e.Success, e.Err)
	})

	// Register custom wire server only when -addr is non-empty; setting
	// -addr="" runs a clean MySQL-only deployment without exposing port 4200.
	if strings.TrimSpace(*address) != "" {
		wireComponent := &WireServerComponent{
			server: srv,
			addr:   *address,
			tls:    tlsConfig,
		}
		prodServer.Lifecycle.RegisterComponent(wireComponent)
	} else {
		defer func() { _ = srv.Close() }()
	}

	// Start MySQL protocol server if enabled
	var mysqlComponent *MySQLServerComponent
	if *enableMySQL {
		mysqlSrv := protocol.NewMySQLServer(db, catalog.MySQLServerVersion)
		mysqlSrv.SetAdmissionController(prodServer)
		// -max-connections applied only to the wire protocol before.
		mysqlSrv.SetMaxConnections(*maxConnections)
		if dir := resolveBinlogDir(*binlogDir, os.Getenv("COBALTDB_BINLOG_DIR")); dir != "" {
			sid := resolveServerID(*serverID, os.Getenv("COBALTDB_SERVER_ID"))
			bw, err := binlog.OpenWriter(binlog.Config{
				Dir:           dir,
				ServerID:      sid,
				ServerUUID:    db.ServerUUID(),
				ServerVersion: catalog.MySQLServerVersion,
			})
			if err != nil {
				log.Fatalf("Invalid -binlog-dir %q: %v", dir, err) // #nosec G706 -- operator-supplied flag, quoted
			}
			defer func() { _ = bw.Close() }()
			mysqlSrv.SetBinlogDir(dir)
			mysqlSrv.SetBinlogWriter(bw)
		}
		if !*inMemory {
			if err := mysqlSrv.SetReplicaStatePath(filepath.Join(*dataDir, "replica.json")); err != nil {
				log.Fatalf("Failed to load replica state: %v", err)
			}
		}
		if err := mysqlSrv.SetAuthPlugin(*mysqlAuthPlugin); err != nil {
			log.Fatalf("Invalid -mysql-auth-plugin: %v", err)
		}
		if err := mysqlSrv.SetMaxAllowedPacket(*mysqlMaxPacket); err != nil {
			log.Fatalf("Invalid -mysql-max-allowed-packet: %v", err)
		}
		if err := mysqlSrv.SetWaitTimeout(time.Duration(*mysqlWaitTimeout) * time.Second); err != nil {
			log.Fatalf("Invalid -mysql-wait-timeout: %v", err)
		}
		mysqlSrv.SetLocalInfileEnabled(*localInfile)
		if *maxLocalInfileBytes < 0 {
			log.Fatalf("Invalid -max-local-infile-bytes: must be >= 0 (got %d)", *maxLocalInfileBytes)
		}
		mysqlSrv.SetMaxLocalInfileBytes(*maxLocalInfileBytes)
		// Share the wire server's authenticator so both protocols use the same user store
		if *authEnabled {
			mysqlSrv.SetAuthenticator(srv.GetAuthenticator())
			mysqlSrv.SetAllowCleartextAuth(*allowCleartextAuth)
		}
		var databases *protocol.Databases
		if *multiDatabase {
			if *inMemory {
				log.Fatalf("-multi-database needs a data directory (not -in-memory)")
			}
			databases, err = protocol.NewDatabases(db, filepath.Join(*dataDir, "databases"), func(path string) (*engine.DB, error) {
				return engine.Open(path, opts)
			})
			if err != nil {
				log.Fatalf("Failed to set up databases: %v", err)
			}
			mysqlSrv.SetDatabases(databases)
			log.Printf("Multi-database mode: databases in %s", filepath.Join(*dataDir, "databases"))
		}
		mysqlComponent = &MySQLServerComponent{
			databases: databases,
			server:    mysqlSrv,
			addr:      *mysqlAddr,
			tls:       tlsConfig,
			// With -tls, MySQL clients must upgrade to TLS unless
			// -allow-cleartext-auth explicitly permits plaintext.
			requireTLS: !*allowCleartextAuth,
		}
		if *mysqlAutoTLS && (tlsConfig == nil || !tlsConfig.Enabled) {
			mysqlComponent.autoTLSDir = *dataDir
			if *inMemory {
				mysqlComponent.autoTLSDir = ""
			}
			mysqlComponent.autoTLS = true
		}
		prodServer.Lifecycle.RegisterComponent(mysqlComponent)
	}

	if *pprofAddr != "" {
		pprofSrv, err := startManagedPprofServer(*pprofAddr)
		if err != nil {
			log.Fatalf("Failed to start pprof server: %v", err)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = pprofSrv.Shutdown(ctx)
		}()
	}

	// Start production server
	if err := prodServer.Start(); err != nil {
		log.Fatalf("Failed to start production server: %v", err)
	}

	// Print startup information
	if *address != "" {
		if tlsConfig != nil && tlsConfig.Enabled {
			log.Printf("Wire protocol listening on: %s (TLS enabled)", *address)
		} else {
			log.Printf("Wire protocol listening on: %s", *address)
		}
	}
	if *enableMySQL {
		log.Printf("MySQL protocol listening on: %s", *mysqlAddr)
	}
	if *enableHealthServer {
		log.Printf("Health server listening on: %s", *healthAddr)
		log.Printf("Health endpoints: /health, /ready, /healthz")
	}
	log.Printf("Server is ready. Press Ctrl+C to shutdown gracefully.")

	// Wait for shutdown signal
	prodServer.Wait()

	// Close database engine (flushes WAL, checkpoints, releases resources)
	// A close error means some state did not reach the data file (the WAL is
	// kept for replay on the next start); exit non-zero so supervisors and
	// operators notice instead of treating it as a clean shutdown.
	if err := db.Close(); err != nil {
		log.Printf("ERROR: database close error: %v", err)
		log.Println("Server stopped with errors.")
		os.Exit(1)
	}

	log.Println("Server stopped.")
}

// stringListFlag collects every occurrence of a repeatable string flag.
type stringListFlag []string

func (f *stringListFlag) String() string { return strings.Join(*f, ",") }

func (f *stringListFlag) Set(v string) error {
	*f = append(*f, v)
	return nil
}

func resolveLogFormat(configValue, envValue string) (cblogger.Format, error) {
	selected := configValue
	if envValue != "" {
		selected = envValue
	}
	return cblogger.ParseFormat(selected)
}

func configureServerLogging(format cblogger.Format, output io.Writer) *cblogger.Logger {
	base := cblogger.NewWithFormat(cblogger.InfoLevel, output, format)
	cblogger.SetGlobalLogger(base.WithComponent("global"))
	log.SetFlags(0)
	log.SetPrefix("")
	log.SetOutput(base.WithComponent("stdlib").Writer())
	return base.WithComponent("server")
}

type serverFlagValues struct {
	address, mysqlAddr, dataDir     *string
	cacheSize, maxConnections       *int
	connectionTimeout, queryTimeout *time.Duration
	authEnabled, tlsEnabled         *bool
	tlsCert, tlsKey                 *string
	enableMySQL                     *bool
	mysqlAuthPlugin                 *string
	mysqlMaxPacket                  *int
	mysqlWaitTimeout                *int
	mysqlAutoTLS                    *bool
	localInfile                     *bool
	maxLocalInfileBytes             *int64
	indexAdvisor                    *bool
	healthAddr                      *string
	healthTLS                       *bool
	multiDatabase                   *bool
	binlogDir                       *string
	serverID                        *uint
	walArchiveDir                   *string
}

func applyConfigDefaults(cv *configFileValues, explicit map[string]bool, values serverFlagValues) {
	if cv == nil {
		return
	}
	if !explicit["addr"] && cv.Address != "" {
		*values.address = cv.Address
	}
	if !explicit["mysql-addr"] && cv.MySQLAddr != "" {
		*values.mysqlAddr = cv.MySQLAddr
	}
	if !explicit["data"] && cv.DataDir != "" {
		*values.dataDir = cv.DataDir
	}
	if !explicit["cache"] && cv.CacheSize > 0 {
		*values.cacheSize = cv.CacheSize
	}
	if !explicit["max-connections"] && cv.MaxConns > 0 {
		*values.maxConnections = cv.MaxConns
	}
	if !explicit["connection-timeout"] && cv.ReadTimeout > 0 {
		*values.connectionTimeout = time.Duration(cv.ReadTimeout) * time.Second
	}
	if !explicit["query-timeout"] && cv.WriteTimeout > 0 {
		*values.queryTimeout = time.Duration(cv.WriteTimeout) * time.Second
	}
	if !explicit["auth"] && cv.AuthEnabled != nil {
		*values.authEnabled = *cv.AuthEnabled
	}
	if !explicit["tls"] && cv.TLSEnabled != nil {
		*values.tlsEnabled = *cv.TLSEnabled
	}
	if !explicit["tls-cert"] && cv.TLSCertFile != "" {
		*values.tlsCert = cv.TLSCertFile
	}
	if !explicit["tls-key"] && cv.TLSKeyFile != "" {
		*values.tlsKey = cv.TLSKeyFile
	}
	if !explicit["mysql"] && cv.MySQLEnabled != nil {
		*values.enableMySQL = *cv.MySQLEnabled
	}
	if !explicit["mysql-auth-plugin"] && cv.MySQLAuthPlugin != "" && values.mysqlAuthPlugin != nil {
		*values.mysqlAuthPlugin = cv.MySQLAuthPlugin
	}
	if !explicit["mysql-max-allowed-packet"] && cv.MySQLMaxAllowedPacket > 0 && values.mysqlMaxPacket != nil {
		*values.mysqlMaxPacket = cv.MySQLMaxAllowedPacket
	}
	if !explicit["mysql-wait-timeout"] && cv.MySQLWaitTimeout > 0 && values.mysqlWaitTimeout != nil {
		*values.mysqlWaitTimeout = cv.MySQLWaitTimeout
	}
	if !explicit["multi-database"] && cv.MultiDatabase != nil && values.multiDatabase != nil {
		*values.multiDatabase = *cv.MultiDatabase
	}
	if !explicit["mysql-auto-tls"] && cv.MySQLAutoTLS != nil && values.mysqlAutoTLS != nil {
		*values.mysqlAutoTLS = *cv.MySQLAutoTLS
	}
	if !explicit["local-infile"] && cv.LocalInfile != nil && values.localInfile != nil {
		*values.localInfile = *cv.LocalInfile
	}
	if !explicit["max-local-infile-bytes"] && cv.MaxLocalInfileBytes > 0 && values.maxLocalInfileBytes != nil {
		*values.maxLocalInfileBytes = cv.MaxLocalInfileBytes
	}
	if !explicit["index-advisor"] && cv.IndexAdvisor != nil && values.indexAdvisor != nil {
		*values.indexAdvisor = *cv.IndexAdvisor
	}
	if !explicit["health-addr"] && cv.HealthAddr != "" {
		*values.healthAddr = cv.HealthAddr
	}
	if !explicit["health-tls"] && cv.HealthTLS != nil && values.healthTLS != nil {
		*values.healthTLS = *cv.HealthTLS
	}
	if !explicit["binlog-dir"] && cv.BinlogDir != "" && values.binlogDir != nil {
		*values.binlogDir = cv.BinlogDir
	}
	if !explicit["server-id"] && cv.ServerID >= 1 && values.serverID != nil {
		*values.serverID = cv.ServerID
	}
	if !explicit["wal-archive-dir"] && cv.WALArchiveDir != "" && values.walArchiveDir != nil {
		*values.walArchiveDir = cv.WALArchiveDir
	}
}

func durationSeconds(value time.Duration) int {
	if value <= 0 {
		return 0
	}
	seconds := value / time.Second
	if value%time.Second != 0 {
		seconds++
	}
	return int(seconds)
}

func applyHardeningEnv(localInfile *bool, maxLocalInfileBytes *int64, indexAdvisor *bool, healthTLS *bool) error {
	if err := envBool("COBALTDB_LOCAL_INFILE", localInfile); err != nil {
		return err
	}
	if raw, ok := os.LookupEnv("COBALTDB_MAX_LOCAL_INFILE_BYTES"); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil || n < 0 {
			return fmt.Errorf("COBALTDB_MAX_LOCAL_INFILE_BYTES=%q: must be a non-negative integer", raw)
		}
		*maxLocalInfileBytes = n
	}
	if err := envBool("COBALTDB_INDEX_ADVISOR", indexAdvisor); err != nil {
		return err
	}
	if err := envBool("COBALTDB_HEALTH_TLS", healthTLS); err != nil {
		return err
	}
	return nil
}

func applyEnvOverrides(
	dataDir *string,
	address *string,
	mysqlAddr *string,
	enableMySQL *bool,
	inMemory *bool,
	cacheSize *int,
	maxConnections *int,
	connectionTimeout *time.Duration,
	queryTimeout *time.Duration,
	authEnabled *bool,
	tlsEnabled *bool,
	tlsCert *string,
	tlsKey *string,
	tlsGenCert *bool,
	healthAddr *string,
	enableHealthServer *bool,
	enableCircuitBreaker *bool,
	enableRetry *bool,
	allowRemoteMetrics *bool,
	adminToken *string,
	allowCleartextAuth *bool,
	shutdownTimeout *time.Duration,
	drainTimeout *time.Duration,
) error {
	envString("COBALTDB_DATA_DIR", dataDir)
	envString("COBALTDB_STORAGE_DATA_DIR", dataDir)
	envString("COBALTDB_ADDR", address)
	envString("COBALTDB_SERVER_ADDR", address)
	envString("COBALTDB_MYSQL_ADDR", mysqlAddr)
	envString("COBALTDB_HEALTH_ADDR", healthAddr)
	envString("COBALTDB_TLS_CERT_FILE", tlsCert)
	envString("COBALTDB_TLS_KEY_FILE", tlsKey)
	envString("COBALTDB_ADMIN_TOKEN", adminToken)

	if err := envBool("COBALTDB_MYSQL_ENABLED", enableMySQL); err != nil {
		return err
	}
	if err := envBool("COBALTDB_IN_MEMORY", inMemory); err != nil {
		return err
	}
	if err := envInt("COBALTDB_CACHE_SIZE", cacheSize); err != nil {
		return err
	}
	if err := envInt("COBALTDB_MAX_CONNECTIONS", maxConnections); err != nil {
		return err
	}
	if err := envDuration("COBALTDB_CONNECTION_TIMEOUT", connectionTimeout); err != nil {
		return err
	}
	if err := envDuration("COBALTDB_QUERY_TIMEOUT", queryTimeout); err != nil {
		return err
	}
	if err := envBool("COBALTDB_AUTH_ENABLED", authEnabled); err != nil {
		return err
	}
	if err := envBool("COBALTDB_SECURITY_AUTH_ENABLED", authEnabled); err != nil {
		return err
	}
	if err := envBool("COBALTDB_TLS_ENABLED", tlsEnabled); err != nil {
		return err
	}
	if err := envBool("COBALTDB_TLS_GEN_CERT", tlsGenCert); err != nil {
		return err
	}
	if err := envBool("COBALTDB_HEALTH_SERVER_ENABLED", enableHealthServer); err != nil {
		return err
	}
	if err := envBool("COBALTDB_CIRCUIT_BREAKER_ENABLED", enableCircuitBreaker); err != nil {
		return err
	}
	if err := envBool("COBALTDB_RETRY_ENABLED", enableRetry); err != nil {
		return err
	}
	if err := envBool("COBALTDB_REMOTE_METRICS_ENABLED", allowRemoteMetrics); err != nil {
		return err
	}
	if err := envBool("COBALTDB_ALLOW_CLEARTEXT_AUTH", allowCleartextAuth); err != nil {
		return err
	}
	if err := envDuration("COBALTDB_SHUTDOWN_TIMEOUT", shutdownTimeout); err != nil {
		return err
	}
	if err := envDuration("COBALTDB_DRAIN_TIMEOUT", drainTimeout); err != nil {
		return err
	}

	return nil
}

func prepareDataDir(path string) (string, error) {
	cleanPath := filepath.Clean(strings.TrimSpace(path))
	if cleanPath == "" || cleanPath == "." {
		return "", fmt.Errorf("data directory must be explicit")
	}
	if err := rejectDataDirSymlinkPathComponents(cleanPath); err != nil {
		return "", err
	}

	info, statErr := os.Lstat(cleanPath)
	preexisting := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return "", fmt.Errorf("failed to stat data directory: %w", statErr)
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("data directory must not be a symlink: %s", cleanPath)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("data path must be a directory: %s", cleanPath)
		}
	}

	if err := os.MkdirAll(cleanPath, 0750); err != nil {
		return "", err
	}
	if err := rejectDataDirSymlinkPathComponents(cleanPath); err != nil {
		return "", err
	}
	if err := os.Chmod(cleanPath, 0750); err != nil { // #nosec G302 -- directory needs execute bits for traversal; group access is intentional for server data administration.
		return "", fmt.Errorf("failed to set data directory permissions: %w", err)
	}

	openedInfo, err := os.Stat(cleanPath)
	if err != nil {
		return "", fmt.Errorf("failed to stat data directory after create: %w", err)
	}
	if !openedInfo.IsDir() {
		return "", fmt.Errorf("data path must be a directory: %s", cleanPath)
	}
	if preexisting && !os.SameFile(info, openedInfo) {
		return "", fmt.Errorf("data directory changed while opening: %s", cleanPath)
	}

	return cleanPath, nil
}

func rejectDataDirSymlinkPathComponents(path string) error {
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
			return fmt.Errorf("failed to stat data directory component: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("data directory component must not be a symlink: %s", current)
		}
	}
	return nil
}

func validateAuthTransport(wireAddr, mysqlAddr string, authEnabled, tlsEnabled, mysqlEnabled, allowCleartextAuth bool) error {
	if !authEnabled || allowCleartextAuth {
		return nil
	}
	// An empty -addr starts no wire listener (MySQL-only deployment).
	if !tlsEnabled && strings.TrimSpace(wireAddr) != "" && !isLoopbackListenAddress(wireAddr) {
		return fmt.Errorf("authentication without TLS is not allowed on non-loopback wire address %q; enable TLS, bind to loopback, or set -allow-cleartext-auth for development", wireAddr)
	}
	// With TLS enabled the MySQL listener requires it (see MySQLServerComponent).
	if mysqlEnabled && !tlsEnabled && !isLoopbackListenAddress(mysqlAddr) {
		return fmt.Errorf("MySQL authentication on non-loopback address %q is cleartext; enable TLS, bind MySQL to loopback, disable MySQL, or set -allow-cleartext-auth for development", mysqlAddr)
	}
	return nil
}

func validateAdminCredentials(authEnabled bool, adminUser, adminPass string) error {
	if !authEnabled {
		return nil
	}
	if strings.TrimSpace(adminUser) == "" {
		return fmt.Errorf("admin username cannot be empty when authentication is enabled")
	}
	if adminPass == "" {
		return fmt.Errorf("admin password cannot be empty when authentication is enabled")
	}
	if adminUser == "admin" && adminPass == "admin" {
		return fmt.Errorf("default admin credentials are not allowed; set -admin-pass or COBALTDB_ADMIN_PASSWORD to a unique secret")
	}
	return nil
}

func isLoopbackListenAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" || host == "0.0.0.0" || host == "::" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// applyBackupEnv applies COBALTDB_BACKUP_DIR, COBALTDB_BACKUP_INTERVAL and
// COBALTDB_BACKUP_KEEP over the backup flags.
func applyBackupEnv(dir *string, interval *time.Duration, keep *int) error {
	envString("COBALTDB_BACKUP_DIR", dir)
	if err := envDuration("COBALTDB_BACKUP_INTERVAL", interval); err != nil {
		return err
	}
	return envInt("COBALTDB_BACKUP_KEEP", keep)
}

// applyBackupOptions enables scheduled hot backups into dir. They replace
// copying the live data files, which is not crash-consistent.
func applyBackupOptions(dir string, interval time.Duration, keep int, inMemory bool, opts *engine.Options) error {
	if dir == "" {
		return nil
	}
	if inMemory {
		return fmt.Errorf("-backup-dir requires a disk database")
	}
	if interval < time.Minute {
		return fmt.Errorf("-backup-interval must be at least 1m, got %v", interval)
	}
	if keep < 1 {
		return fmt.Errorf("-backup-keep must be at least 1, got %d", keep)
	}
	opts.Backup.Dir = dir
	opts.Backup.Interval = interval
	opts.Backup.MaxBackups = keep
	return nil
}

func applyBackupEncryptionEnv(encrypt *bool, keyFile *string) error {
	if err := envBool("COBALTDB_BACKUP_ENCRYPT", encrypt); err != nil {
		return err
	}
	envString("COBALTDB_BACKUP_KEY_FILE", keyFile)
	return nil
}

func applyBackupEncryptionOptions(encrypt bool, keyFile string, opts *engine.Options) error {
	if !encrypt {
		return nil
	}
	if strings.TrimSpace(keyFile) == "" {
		return fmt.Errorf("-backup-encrypt requires -backup-key-file")
	}
	opts.Backup.Encrypt = true
	opts.Backup.KeyFile = keyFile
	return nil
}

func envString(name string, target *string) {
	if value := os.Getenv(name); value != "" {
		*target = value
	}
}

func envBool(name string, target *bool) error {
	value := os.Getenv(name)
	if value == "" {
		return nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fmt.Errorf("%s must be a boolean: %w", name, err)
	}
	*target = parsed
	return nil
}

func envInt(name string, target *int) error {
	value := os.Getenv(name)
	if value == "" {
		return nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("%s must be an integer: %w", name, err)
	}
	if parsed <= 0 {
		return fmt.Errorf("%s must be greater than zero", name)
	}
	*target = parsed
	return nil
}

func envDuration(name string, target *time.Duration) error {
	value := os.Getenv(name)
	if value == "" {
		return nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("%s must be a duration: %w", name, err)
	}
	if parsed <= 0 {
		return fmt.Errorf("%s must be greater than zero", name)
	}
	*target = parsed
	return nil
}

// WireServerComponent wraps the wire protocol server as a lifecycle component
type WireServerComponent struct {
	server *server.Server
	addr   string
	tls    *server.TLSConfig
}

func (w *WireServerComponent) Name() string {
	return "wire-server"
}

func (w *WireServerComponent) Start(ctx context.Context) error {
	if w.server.GetAuthenticator().IsEnabled() && (w.tls == nil || !w.tls.Enabled) {
		log.Println("WARNING: Authentication is enabled but TLS is disabled. Passwords will be sent in cleartext.")
	}

	listener, err := net.Listen("tcp", w.addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", w.addr, err)
	}

	if w.tls != nil && w.tls.Enabled {
		tlsConf, err := server.LoadTLSConfig(w.tls)
		if err != nil {
			if closeErr := listener.Close(); closeErr != nil {
				return fmt.Errorf("failed to load TLS config: %w; listener close failed: %v", err, closeErr)
			}
			return fmt.Errorf("failed to load TLS config: %w", err)
		}
		listener = server.GetTLSListener(listener, tlsConf)
	}

	go func() {
		if err := w.server.ListenOnListener(listener); err != nil {
			log.Printf("Wire server error: %v", err)
		}
	}()
	return nil
}

func (w *WireServerComponent) Stop(ctx context.Context) error {
	return w.server.Close()
}

func (w *WireServerComponent) Health() server.HealthStatus {
	if w.server == nil {
		return server.HealthStatus{Healthy: false, Message: "server not initialized"}
	}
	return server.HealthStatus{
		Healthy: true,
		Message: fmt.Sprintf("wire server running, %d clients", w.server.ClientCount()),
	}
}

// MySQLServerComponent wraps the MySQL protocol server as a lifecycle component
type MySQLServerComponent struct {
	server     *protocol.MySQLServer
	databases  *protocol.Databases // multi-database mode
	addr       string
	tls        *server.TLSConfig
	requireTLS bool
	// autoTLS offers optional TLS with a self-signed certificate when no
	// TLS is configured, as MySQL does (auto_generate_certs): clients that
	// insist on TLS (MariaDB 11.4+ tools) could not connect. The
	// certificate is kept in autoTLSDir (a temporary directory for an
	// in-memory server).
	autoTLS        bool
	autoTLSDir     string
	autoTLSTempDir string
}

// autoTLSConfig creates or reuses the self-signed certificate of autoTLS.
func (m *MySQLServerComponent) autoTLSConfig() (*tls.Config, error) {
	dir := m.autoTLSDir
	if dir == "" {
		tmp, err := os.MkdirTemp("", "cobaltdb-mysql-tls-")
		if err != nil {
			return nil, err
		}
		m.autoTLSTempDir = tmp
		dir = tmp
	}
	return server.LoadTLSConfig(&server.TLSConfig{
		Enabled:             true,
		GenerateSelfSigned:  true,
		CertFile:            filepath.Join(dir, "mysql-server-cert.pem"),
		KeyFile:             filepath.Join(dir, "mysql-server-key.pem"),
		SelfSignedOrg:       "CobaltDB Auto-Generated Server Certificate",
		SelfSignedValidDays: 365, // regenerated at startup once expired (verifyCertificate)
	})
}

func (m *MySQLServerComponent) Name() string {
	return "mysql-server"
}

func (m *MySQLServerComponent) Start(ctx context.Context) error {
	if m.tls != nil && m.tls.Enabled {
		tlsConf, err := server.LoadTLSConfig(m.tls)
		if err != nil {
			return fmt.Errorf("failed to load TLS config for MySQL: %w", err)
		}
		m.server.SetTLSConfig(tlsConf, m.requireTLS)
	} else if m.autoTLS {
		tlsConf, err := m.autoTLSConfig()
		if err != nil {
			// Optional TLS: the server still serves plaintext clients.
			log.Printf("WARNING: MySQL auto TLS disabled: %v", err)
		} else {
			m.server.SetTLSConfig(tlsConf, false)
		}
	}
	if err := m.server.Listen(m.addr); err != nil {
		return err
	}
	return nil
}

func (m *MySQLServerComponent) Stop(ctx context.Context) error {
	err := m.server.Close()
	if m.databases != nil {
		// The separate databases close after their connections.
		err = errors.Join(err, m.databases.Close())
	}
	if m.autoTLSTempDir != "" {
		_ = os.RemoveAll(m.autoTLSTempDir)
		m.autoTLSTempDir = ""
	}
	return err
}

// Drain implements server.Drainer: idle MySQL connections close at once,
// busy ones after their command.
func (m *MySQLServerComponent) Drain(ctx context.Context) error {
	return m.server.Drain(ctx)
}

func (m *MySQLServerComponent) Health() server.HealthStatus {
	if m.server == nil || m.server.Addr() == nil {
		return server.HealthStatus{
			Healthy: false,
			Message: "MySQL protocol server not listening",
		}
	}
	return server.HealthStatus{
		Healthy: true,
		Message: "MySQL protocol server running",
	}
}

// serverEngineOptions builds the engine options from the server's flags,
// starting from the engine's defaults: building Options from scratch left
// their switches false, so the server ran without the scheduler,
// auto-checkpoint, auto-vacuum and auto-analyze, and its WAL grew until
// shutdown (and was replayed in full on the next start).
func serverEngineOptions(cacheSize int, inMemory bool, maxConnections int, connectionTimeout, queryTimeout time.Duration, fdwAllowedDirs []string) *engine.Options {
	opts := engine.DefaultOptions()
	opts.CoreStorage.CacheSize = cacheSize
	opts.CoreStorage.InMemory = inMemory
	opts.CoreStorage.WALEnabled = engine.BoolPtr(!inMemory)
	opts.ConnectionPool.MaxConnections = maxConnections
	opts.ConnectionPool.ConnectionTimeout = connectionTimeout
	opts.ConnectionPool.QueryTimeout = queryTimeout
	if queryTimeout == 0 {
		// Statements run until they finish, as in MySQL (max_execution_time
		// still bounds SELECTs); the engine's 60 s default suits embedded
		// callers, not a server's LOAD DATA or ALTER TABLE.
		opts.ConnectionPool.QueryTimeout = -1
	}
	opts.Security.FDWAllowedDirs = fdwAllowedDirs
	return opts
}
