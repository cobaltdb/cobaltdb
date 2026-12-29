package catalog

import (
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

// Server description variables MySQL tools read when they connect (MySQL
// Shell stopped with "get_string(0): field is NULL" on @@hostname;
// monitoring and replication tools read @@server_id, @@server_uuid,
// @@gtid_mode, @@log_bin): they all evaluated to NULL. Values that belong
// to a server (@@port, @@have_ssl) are set per session by the MySQL
// protocol and take precedence over these.

var serverUUIDOnce struct {
	sync.Once
	uuid string
}

// newUUIDv4 generates a random RFC 4122 version 4 UUID string.
func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// serverUUID is a random UUID for this process (MySQL keeps one per data
// directory in auto.cnf; disk databases persist it via LoadOrCreateServerUUID).
func serverUUID() string {
	serverUUIDOnce.Do(func() {
		serverUUIDOnce.uuid = newUUIDv4()
	})
	return serverUUIDOnce.uuid
}

// SetServerUUID sets the persisted @@server_uuid for this catalog instance.
func (c *Catalog) SetServerUUID(uuid string) {
	if c == nil || uuid == "" {
		return
	}
	v := uuid
	c.serverUUID.Store(&v)
}

// ServerUUID returns this catalog's persisted server UUID, or the process
// fallback UUID when none has been configured (e.g. :memory: databases).
func (c *Catalog) ServerUUID() string {
	if c != nil {
		if p := c.serverUUID.Load(); p != nil && *p != "" {
			return *p
		}
	}
	return serverUUID()
}

// LoadOrCreateServerUUID reads server-uuid from <dataDir>/auto.cnf in MySQL's
// format ("[auto]\nserver-uuid=<uuid>\n"). When auto.cnf is absent and
// readOnly is false, a new UUIDv4 is generated and persisted atomically with
// 0600 permissions. When readOnly is true and the file is absent, an ephemeral
// UUID is returned without writing to disk.
func LoadOrCreateServerUUID(dataDir string, readOnly bool) (string, error) {
	if dataDir == "" || dataDir == ":memory:" {
		return serverUUID(), nil
	}
	path := filepath.Join(dataDir, "auto.cnf")
	data, err := os.ReadFile(path) // #nosec G304 -- dataDir is the configured database directory.
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(strings.ToLower(line), "server-uuid=") {
				val := strings.TrimSpace(line[len("server-uuid="):])
				if isValidUUID(val) {
					return val, nil
				}
			}
		}
		return "", fmt.Errorf("invalid auto.cnf: missing valid server-uuid in %s", path)
	}
	if !os.IsNotExist(err) {
		return "", fmt.Errorf("read auto.cnf: %w", err)
	}
	if readOnly {
		return serverUUID(), nil
	}
	uuid := newUUIDv4()
	content := fmt.Sprintf("[auto]\nserver-uuid=%s\n", uuid)
	tmp, err := os.CreateTemp(dataDir, ".auto.cnf-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp auto.cnf: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("chmod temp auto.cnf: %w", err)
	}
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("write temp auto.cnf: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("sync temp auto.cnf: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("close temp auto.cnf: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("persist auto.cnf: %w", err)
	}
	return uuid, nil
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func serverInfoVariable(name string) (interface{}, bool) {
	switch name {
	case "hostname":
		host, err := os.Hostname()
		if err != nil {
			host = "localhost"
		}
		return host, true
	case "port":
		return int64(3306), true
	case "server_id":
		return int64(1), true
	case "server_uuid":
		return serverUUID(), true
	case "socket", "datadir", "basedir", "ssl_cipher":
		return "", true // not disclosed / not used
	case "version_compile_os":
		return strings.ToUpper(runtime.GOOS[:1]) + runtime.GOOS[1:], true
	case "version_compile_machine":
		switch runtime.GOARCH {
		case "amd64":
			return "x86_64", true
		case "arm64":
			return "aarch64", true
		}
		return runtime.GOARCH, true
	case "protocol_version":
		return int64(10), true
	case "innodb_version":
		v, _, _ := strings.Cut(MySQLServerVersion, "-")
		return v, true
	case "have_ssl":
		return "DISABLED", true
	case "default_storage_engine", "default_tmp_storage_engine":
		return "InnoDB", true
	case "default_authentication_plugin":
		return "caching_sha2_password", true
	case "authentication_policy":
		return "*,,", true
	case "gtid_mode", "enforce_gtid_consistency", "event_scheduler":
		return "OFF", true
	case "binlog_format":
		return "ROW", true
	case "log_bin", "super_read_only", "general_log", "slow_query_log", "sql_auto_is_null",
		"sql_safe_updates", "max_execution_time", "max_user_connections", "default_week_format":
		return int64(0), true
	case "explicit_defaults_for_timestamp", "sql_quote_show_create":
		return int64(1), true
	case "div_precision_increment":
		return int64(4), true
	case "cte_max_recursion_depth":
		return int64(maxRecursiveCTEDepth), true
	case "group_concat_max_len":
		return int64(1024), true
	case "long_query_time":
		return float64(10), true
	case "innodb_lock_wait_timeout":
		return int64(50), true
	case "lock_wait_timeout":
		return int64(31536000), true
	case "innodb_buffer_pool_size":
		return int64(134217728), true
	case "table_open_cache":
		return int64(4000), true
	case "session_track_system_variables":
		return "time_zone,autocommit,character_set_client,character_set_results,character_set_connection", true
	case "session_track_gtids", "session_track_transaction_info":
		return "OFF", true
	case "session_track_schema":
		return int64(1), true
	case "session_track_state_change":
		return int64(0), true
	// Sizes and switches applications read to tune themselves (Joomla's
	// Smart Search reads max_heap_table_size and failed on a missing row);
	// MySQL 8.4's defaults.
	case "max_heap_table_size", "tmp_table_size":
		return int64(16777216), true
	case "sort_buffer_size", "join_buffer_size":
		return int64(262144), true
	case "read_buffer_size":
		return int64(131072), true
	case "thread_cache_size":
		return int64(9), true
	case "open_files_limit":
		return int64(1048576), true
	case "max_prepared_stmt_count":
		return int64(16382), true
	case "max_sp_recursion_depth":
		return int64(0), true
	case "innodb_file_per_table", "innodb_strict_mode", "local_infile":
		return int64(1), true
	case "innodb_flush_log_at_trx_commit", "sync_binlog":
		return int64(1), true
	case "innodb_default_row_format":
		return "dynamic", true
	case "innodb_page_size":
		return int64(16384), true
	case "sql_require_primary_key", "require_secure_transport":
		return int64(0), true
	case "restrict_fk_on_non_standard_key":
		return int64(1), true
	case "secure_file_priv":
		// The directory LOAD DATA and SELECT ... INTO OUTFILE may use
		// (Options.Security.FDWAllowedDirs); NULL disables them.
		if dir, _ := secureFilePriv.Load().(string); dir != "" {
			return dir, true
		}
		return nil, true
	}
	return nil, false
}

// secureFilePriv is @@secure_file_priv: the first directory server files
// may be read from and written to ("" when none is allowed).
var secureFilePriv atomic.Value

// SetSecureFilePriv sets @@secure_file_priv globally for legacy callers without
// a Catalog instance. Prefer (*Catalog).SetSecureFilePriv for multi-DB isolation.
func SetSecureFilePriv(dir string) {
	secureFilePriv.Store(dir)
}

// SetSecureFilePriv sets @@secure_file_priv for this catalog instance so
// multiple embedded or multi-database engines do not overwrite one another.
func (c *Catalog) SetSecureFilePriv(dir string) {
	if c == nil {
		return
	}
	v := dir
	c.secureFilePriv.Store(&v)
}

// SecureFilePriv returns this catalog's @@secure_file_priv setting, falling
// back to the package-level setting only when unset on the catalog.
func (c *Catalog) SecureFilePriv() string {
	if c != nil {
		if p := c.secureFilePriv.Load(); p != nil {
			return *p
		}
	}
	dir, _ := secureFilePriv.Load().(string)
	return dir
}
