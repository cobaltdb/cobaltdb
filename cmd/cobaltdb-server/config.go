package main

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/audit"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// configFileValues holds values parsed from the optional config file.
// CLI flags and environment variables override these.
type configFileValues struct {
	Address      string
	MySQLAddr    string
	DataDir      string
	CacheSize    int
	AuthEnabled  *bool
	TLSEnabled   *bool
	TLSCertFile  string
	TLSKeyFile   string
	MySQLEnabled *bool
	// MySQLAuthPlugin is [mysql] mysql_auth_plugin.
	MySQLAuthPlugin string
	// MySQLMaxAllowedPacket is [mysql] max_allowed_packet, in bytes.
	MySQLMaxAllowedPacket int
	// MySQLWaitTimeout is [mysql] wait_timeout, in seconds.
	MySQLWaitTimeout int
	// MySQLAutoTLS is [mysql] auto_tls.
	MySQLAutoTLS *bool
	// LocalInfile is [mysql] local_infile.
	LocalInfile *bool
	// MaxLocalInfileBytes is [mysql] max_local_infile_bytes.
	MaxLocalInfileBytes int64
	// IndexAdvisor is [server] index_advisor.
	IndexAdvisor *bool
	// MultiDatabase is [mysql] multi_database.
	MultiDatabase *bool
	// SQLMode is [mysql] sql_mode, the server's sql_mode.
	SQLMode *string
	// TransactionIsolation is [mysql] transaction_isolation, the server's
	// isolation level.
	TransactionIsolation *string
	MaxConns             int
	// MemoryLimit is [server] memory_limit in bytes (memory_limit.go);
	// MemoryLimitSet tells a given 0 (no limit) from an absent key.
	MemoryLimit    int64
	MemoryLimitSet bool
	// MemoryReturn is [server] memory_return (memory_return.go); nil: unset.
	MemoryReturn *bool
	ReadTimeout  int // seconds
	WriteTimeout int // seconds
	HealthAddr   string
	HealthTLS    *bool
	LogFormat    string

	// Engine settings applied by applyConfigEngineOptions.
	DefaultCollation string
	DefaultTimeZone  string
	// CheckpointInterval is [storage] checkpoint_interval.
	CheckpointInterval time.Duration
	SyncMode           string
	EncryptionKeyFile  string
	WALArchiveDir      string
	RLSEnabled         *bool
	AuditEnabled       *bool
	AuditLogFile       string
	AuditFormat        string
	SlowQueryEnabled   *bool
	SlowQueryThreshold time.Duration
	// Replication is the [replication] section (applyReplicationOptions).
	Replication replicationConfigValues
	// BinlogDir is [replication] binlog_dir.
	BinlogDir string
	// ServerID is [replication] server_id (>= 1).
	ServerID uint
}

// knownConfigKeys lists every key the server honors, per section. Any other
// key is an error: unknown keys used to be skipped silently, so a shipped
// config that set encryption_enabled or audit_enabled ran without encryption
// or auditing while looking configured.
var knownConfigKeys = map[string]map[string]bool{
	"server": {"host": true, "port": true, "max_connections": true, "connection_timeout": true,
		"query_timeout": true, "tls_enabled": true, "tls_cert_file": true, "tls_key_file": true, "memory_limit": true, "memory_return": true, "index_advisor": true},
	"mysql":      {"mysql_enabled": true, "mysql_host": true, "mysql_port": true, "mysql_auth_plugin": true, "max_allowed_packet": true, "wait_timeout": true, "auto_tls": true, "local_infile": true, "max_local_infile_bytes": true, "multi_database": true, "sql_mode": true, "transaction_isolation": true},
	"storage":    {"data_dir": true, "cache_size": true, "sync_mode": true, "encryption_key_file": true, "wal_archive_dir": true, "default_collation": true, "default_time_zone": true, "checkpoint_interval": true},
	"security":   {"auth_enabled": true, "rls_enabled": true, "audit_enabled": true, "audit_log_file": true, "audit_format": true},
	"monitoring": {"metrics_port": true, "health_tls": true, "slow_query_enabled": true, "slow_query_threshold": true},
	"logging":    {"log_format": true},
	"replication": {"role": true, "listen": true, "master": true, "mode": true, "token_file": true,
		"tls_cert_file": true, "tls_key_file": true, "tls_ca_file": true, "tls_server_name": true, "sync_timeout": true,
		"binlog_dir": true, "server_id": true},
}

// loadConfigFile parses a CobaltDB configuration file (INI-style) and returns
// the values found. An empty path means no config file. A path that does not
// exist, an unknown section/key, or a value that does not parse is an error:
// a misspelled or unsupported setting must stop startup rather than leave a
// security feature silently off. An empty value ("key =") is treated as unset.
//
// The config format is:
//
//	[section]
//	key = "value"    # or unquoted: true, false, 123, duration
//
// Callers apply the returned values to their flag vars, then CLI flags
// override them via flag.Parse().
func loadConfigFile(path string) (*configFileValues, error) {
	if path == "" {
		return &configFileValues{}, nil
	}
	clean := filepath.Clean(path)
	f, err := os.Open(clean)
	if err != nil {
		return nil, fmt.Errorf("failed to open config file %s: %w", clean, err)
	}
	defer f.Close()

	type entry struct{ section, key string }
	vals := make(map[entry]string)
	var unknown []string

	section := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.TrimSpace(line[1 : len(line)-1])
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		k := strings.TrimSpace(line[:eq])
		v := strings.TrimSpace(line[eq+1:])
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if k == "" {
			continue
		}
		if !knownConfigKeys[section][k] {
			unknown = append(unknown, "["+section+"] "+k)
			continue
		}
		if v == "" || v == "'" || v == "\"" {
			continue // treated as unset
		}
		vals[entry{section, k}] = v
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("error reading config file %s: %w", clean, err)
	}
	if len(unknown) > 0 {
		return nil, fmt.Errorf("config file %s: unknown or unsupported settings: %s", clean, strings.Join(unknown, ", "))
	}
	var parseErrs []string
	badValue := func(section, key, value string, err error) {
		parseErrs = append(parseErrs, fmt.Sprintf("[%s] %s = %q: %v", section, key, value, err))
	}
	parseBool := func(section, key string) *bool {
		v, ok := vals[entry{section, key}]
		if !ok {
			return nil
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			badValue(section, key, v, err)
			return nil
		}
		return &b
	}
	parseDuration := func(section, key string) (time.Duration, bool) {
		v, ok := vals[entry{section, key}]
		if !ok {
			return 0, false
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			badValue(section, key, v, err)
			return 0, false
		}
		return d, true
	}
	parsePositiveInt := func(section, key string) int {
		v, ok := vals[entry{section, key}]
		if !ok {
			return 0
		}
		n, err := strconv.Atoi(v)
		if err == nil && n <= 0 {
			err = fmt.Errorf("must be positive")
		}
		if err != nil {
			badValue(section, key, v, err)
			return 0
		}
		return n
	}

	cv := &configFileValues{}

	cv.Replication = replicationConfigValues{
		Role: vals[entry{"replication", "role"}], Listen: vals[entry{"replication", "listen"}],
		Master: vals[entry{"replication", "master"}], Mode: vals[entry{"replication", "mode"}],
		TokenFile: vals[entry{"replication", "token_file"}], TLSCert: vals[entry{"replication", "tls_cert_file"}],
		TLSKey: vals[entry{"replication", "tls_key_file"}], TLSCA: vals[entry{"replication", "tls_ca_file"}],
		TLSServerName: vals[entry{"replication", "tls_server_name"}],
	}
	if d, ok := parseDuration("replication", "sync_timeout"); ok {
		cv.Replication.SyncTimeout = d
	}
	cv.BinlogDir = vals[entry{"replication", "binlog_dir"}]
	if v, ok := vals[entry{"replication", "server_id"}]; ok {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n < 1 {
			badValue("replication", "server_id", v, fmt.Errorf("must be an integer between 1 and 4294967295"))
		} else {
			cv.ServerID = uint(n)
		}
	}
	cv.MaxConns = parsePositiveInt("server", "max_connections")
	if v, ok := vals[entry{"server", "memory_limit"}]; ok {
		if n, err := parseMemoryLimit(v); err != nil {
			badValue("server", "memory_limit", v, err)
		} else {
			cv.MemoryLimit, cv.MemoryLimitSet = n, true
		}
	}
	if d, ok := parseDuration("server", "connection_timeout"); ok {
		cv.ReadTimeout = int(d.Seconds())
	}
	if d, ok := parseDuration("server", "query_timeout"); ok {
		cv.WriteTimeout = int(d.Seconds())
	}
	cv.TLSEnabled = parseBool("server", "tls_enabled")
	cv.MemoryReturn = parseBool("server", "memory_return")
	cv.TLSCertFile = vals[entry{"server", "tls_cert_file"}]
	cv.TLSKeyFile = vals[entry{"server", "tls_key_file"}]
	cv.MySQLEnabled = parseBool("mysql", "mysql_enabled")
	if v, ok := vals[entry{"mysql", "mysql_auth_plugin"}]; ok {
		switch v {
		case "mysql_native_password", "caching_sha2_password":
			cv.MySQLAuthPlugin = v
		default:
			badValue("mysql", "mysql_auth_plugin", v, fmt.Errorf(`must be "mysql_native_password" or "caching_sha2_password"`))
		}
	}
	cv.MySQLMaxAllowedPacket = parsePositiveInt("mysql", "max_allowed_packet")
	cv.MySQLWaitTimeout = parsePositiveInt("mysql", "wait_timeout")
	cv.MySQLAutoTLS = parseBool("mysql", "auto_tls")
	cv.LocalInfile = parseBool("mysql", "local_infile")
	if v, ok := vals[entry{"mysql", "max_local_infile_bytes"}]; ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			badValue("mysql", "max_local_infile_bytes", v, fmt.Errorf("must be a non-negative integer"))
		} else {
			cv.MaxLocalInfileBytes = n
		}
	}
	cv.IndexAdvisor = parseBool("server", "index_advisor")
	cv.MultiDatabase = parseBool("mysql", "multi_database")
	if v, ok := vals[entry{"mysql", "sql_mode"}]; ok {
		if err := engine.ValidateSQLMode(v); err != nil {
			badValue("mysql", "sql_mode", v, err)
		} else {
			cv.SQLMode = &v
		}
	}
	if v, ok := vals[entry{"mysql", "transaction_isolation"}]; ok {
		if err := engine.ValidateTransactionIsolation(v); err != nil {
			badValue("mysql", "transaction_isolation", v, err)
		} else {
			cv.TransactionIsolation = &v
		}
	}
	cv.DataDir = vals[entry{"storage", "data_dir"}]
	cv.CacheSize = parsePositiveInt("storage", "cache_size")
	cv.EncryptionKeyFile = vals[entry{"storage", "encryption_key_file"}]
	cv.WALArchiveDir = vals[entry{"storage", "wal_archive_dir"}]
	if d, ok := parseDuration("storage", "checkpoint_interval"); ok {
		if d <= 0 {
			badValue("storage", "checkpoint_interval", vals[entry{"storage", "checkpoint_interval"}], fmt.Errorf("must be positive"))
		} else {
			cv.CheckpointInterval = d
		}
	}
	if v, ok := vals[entry{"storage", "default_collation"}]; ok {
		if err := validateCollationName(v); err != nil {
			badValue("storage", "default_collation", v, err)
		} else {
			cv.DefaultCollation = v
		}
	}
	if v, ok := vals[entry{"storage", "default_time_zone"}]; ok {
		if _, err := engine.ParseTimeZone(v, nil); err != nil {
			badValue("storage", "default_time_zone", v, err)
		} else {
			cv.DefaultTimeZone = v
		}
	}
	if v, ok := vals[entry{"storage", "sync_mode"}]; ok {
		switch strings.ToLower(v) {
		case "full", "normal":
			cv.SyncMode = strings.ToLower(v)
		default:
			badValue("storage", "sync_mode", v, fmt.Errorf(`must be "full" or "normal"`))
		}
	}
	cv.AuthEnabled = parseBool("security", "auth_enabled")
	cv.RLSEnabled = parseBool("security", "rls_enabled")
	cv.AuditEnabled = parseBool("security", "audit_enabled")
	cv.AuditLogFile = vals[entry{"security", "audit_log_file"}]
	if v, ok := vals[entry{"security", "audit_format"}]; ok {
		switch v {
		case "json", "text":
			cv.AuditFormat = v
		default:
			badValue("security", "audit_format", v, fmt.Errorf(`must be "json" or "text"`))
		}
	}
	if v, ok := vals[entry{"monitoring", "metrics_port"}]; ok {
		if _, err := strconv.ParseUint(v, 10, 16); err != nil {
			badValue("monitoring", "metrics_port", v, err)
		} else {
			cv.HealthAddr = "127.0.0.1:" + v
		}
	}
	cv.HealthTLS = parseBool("monitoring", "health_tls")
	cv.SlowQueryEnabled = parseBool("monitoring", "slow_query_enabled")
	if d, ok := parseDuration("monitoring", "slow_query_threshold"); ok {
		cv.SlowQueryThreshold = d
	}
	cv.LogFormat = vals[entry{"logging", "log_format"}]
	if len(parseErrs) > 0 {
		return nil, fmt.Errorf("config file %s: invalid values: %s", clean, strings.Join(parseErrs, "; "))
	}

	// Compose addresses from host+port
	if h, ok := vals[entry{"server", "host"}]; ok {
		if p, ok2 := vals[entry{"server", "port"}]; ok2 {
			cv.Address = netJoinHostPort(h, p)
		}
	}
	if h, ok := vals[entry{"mysql", "mysql_host"}]; ok {
		if p, ok2 := vals[entry{"mysql", "mysql_port"}]; ok2 {
			cv.MySQLAddr = netJoinHostPort(h, p)
		}
	}

	return cv, nil
}

// applyConfigEngineOptions applies the config file's engine settings (sync
// mode, encryption key file, RLS, audit log, slow query log) to opts.
func applyConfigEngineOptions(cv *configFileValues, opts *engine.Options) error {
	if cv == nil {
		return nil
	}
	if cv.DefaultCollation != "" {
		opts.DefaultCollation = cv.DefaultCollation
	}
	if cv.DefaultTimeZone != "" {
		opts.DefaultTimeZone = cv.DefaultTimeZone
	}
	if cv.CheckpointInterval > 0 {
		opts.Maintenance.CheckpointInterval = cv.CheckpointInterval
	}
	switch cv.SyncMode {
	case "full":
		opts.CoreStorage.SyncMode = engine.SyncFull
	case "normal":
		opts.CoreStorage.SyncMode = engine.SyncNormal
	}
	if cv.EncryptionKeyFile != "" {
		key, err := readEncryptionKeyFile(cv.EncryptionKeyFile)
		if err != nil {
			return err
		}
		opts.Security.EncryptionKey = key
	}
	if cv.RLSEnabled != nil {
		opts.Security.EnableRLS = *cv.RLSEnabled
	}
	if cv.AuditEnabled != nil && *cv.AuditEnabled {
		if cv.AuditLogFile == "" {
			return fmt.Errorf("config: [security] audit_enabled requires audit_log_file")
		}
		ac := audit.DefaultConfig()
		ac.Enabled = true
		ac.LogFile = cv.AuditLogFile
		if cv.AuditFormat != "" {
			ac.LogFormat = cv.AuditFormat
		}
		ac.LogDDL = true
		ac.LogFailedLogins = true
		opts.Security.AuditConfig = ac
	}
	if cv.SlowQueryEnabled != nil {
		opts.SlowQueryLog.EnableSlowQueryLog = *cv.SlowQueryEnabled
	}
	if cv.SlowQueryThreshold > 0 {
		opts.SlowQueryLog.Threshold = cv.SlowQueryThreshold
	}
	return nil
}

// readEncryptionKeyFile reads a 32-byte AES-256 key stored either raw or as
// 64 hexadecimal characters (surrounding whitespace ignored).
func readEncryptionKeyFile(path string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Clean(path)) // #nosec G304 -- operator-configured key file path.
	if err != nil {
		return nil, fmt.Errorf("config: read encryption_key_file: %w", err)
	}
	if trimmed := strings.TrimSpace(string(data)); len(trimmed) == 64 {
		if key, err := hex.DecodeString(trimmed); err == nil {
			return key, nil
		}
	}
	if len(data) != 32 {
		return nil, fmt.Errorf("config: encryption_key_file must hold a 32-byte key (raw) or 64 hex characters, got %d bytes", len(data))
	}
	return data, nil
}

// netJoinHostPort joins host and port into "host:port", wrapping IPv6
// addresses in brackets as needed.
func netJoinHostPort(host, port string) string {
	host = strings.TrimSpace(host)
	port = strings.TrimSpace(port)
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	return host + ":" + port
}

// validateCollationName accepts a MySQL collation name (utf8mb4_bin,
// utf8mb4_0900_ai_ci, ...); names ending in _ci compare case-insensitively.
func validateCollationName(name string) error {
	if name == "" {
		return fmt.Errorf("empty collation name")
	}
	for _, r := range name {
		if !(r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return fmt.Errorf("invalid collation name %q", name)
		}
	}
	return nil
}
